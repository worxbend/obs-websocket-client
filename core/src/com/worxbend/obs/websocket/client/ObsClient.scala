package com.worxbend.obs.websocket.client

import com.worxbend.obs.websocket.client.protocol.*
import com.worxbend.obs.websocket.client.util.{Defect, TimedTake, Utf8}
import ox.*
import com.worxbend.obs.websocket.client.SessionActor.closeUninterruptibly
import ox.channels.{Actor, ActorRef, BufferCapacity, Channel, ChannelClosed}
import com.github.plokhotnyuk.jsoniter_scala.core.JsonWriterException
import scala.util.control.NonFatal

/** Scoped single-connection entry point: [[withTransport]] owns one OBS connection for exactly the callback's
  * lifetime, with all workers joined before it returns (Ox structured concurrency). There is no automatic reconnect
  * and no request replay. Callers typically come in through a backend module (`transport.sttp`, `transport.okhttp`,
  * …), which builds the transport; the `reconnect` package adds opt-in retry on top.
  */
object ObsClient:
  /** Reader and writer forks, user request fibers and cleanup tells all post to the actor; 256 in-flight requests can
    * each contribute a registration plus a completion tell in one burst. Invocations never block mid-invocation, so a
    * larger mailbox only absorbs bursts where the Ox default of 16 would throttle senders.
    */
  private val mailboxCapacity: BufferCapacity = BufferCapacity(1024)

  /** Owns one connection. All workers terminate before this method returns. The socket is closed in the scope body
    * before Ox interrupts and joins its reader. Reconnection and automatic request replay are deliberately disabled.
    *
    * Expected failures — transport loss, protocol violations, timeouts — are reported as `Left(ObsError)`. An exception
    * thrown by the `use` callback is a defect: it propagates raw after the transport is closed, never wrapped in an
    * `ObsError`. The same holds for an exception thrown by `PasswordProvider.password()`.
    */
  def withTransport[A](
    transport:    ObsTransport,
    config:       ObsConfig = ObsConfig(),
    dependencies: SessionDependencies = SessionDependencies.live,
  )(use: ObsSession => A): Either[ObsError, A] =
    supervised:
      try
        for
          valid    <- config.validate
          password <- valid.passwordProvider.password()
          result   <- run(transport = transport, config = valid, password = password, dependencies = dependencies)(use =
                      use
                    )
        yield result
      // Ordinary cleanup defects must not mask the result, but interruption and fatal errors still propagate.
      finally
        try transport.close()
        catch case NonFatal(_) => ()

  private def run[A](
    transport:    ObsTransport,
    config:       ObsConfig,
    password:     Option[String],
    dependencies: SessionDependencies,
  )(use: ObsSession => A)(using Ox): Either[ObsError, A] =
    val ids              = new CorrelationIds
    val outgoing         = Channel.buffered[WireMessage](config.outgoingCapacity)
    val identified       = Channel.buffered[Either[ObsError, ConnectionMetadata]](1)
    given BufferCapacity = mailboxCapacity
    val logic            = Actor.create(
      new SessionLogic(config = config, authenticationPassword = password, outgoing = outgoing, identified = identified)
    )
    forkDiscard(writerLoop(transport = transport, outgoing = outgoing, logic = logic))
    forkDiscard(readerLoop(transport = transport, config = config, logic = logic))
    try
      TimedTake.within(timeout = config.handshakeTimeout)(take = identified.receive())
        .getOrElse(identifiedOrTimeout(identified))
        .flatMap: initial =>
          val provisional =
            new ObsSession(metadata = initial, config = config, dependencies = dependencies, logic = logic, ids = ids)
          provisional.discoverVersion
            .flatMap: version =>
              parseAvailableRequests(version = version).map: available =>
                use(
                  new ObsSession(
                    metadata     = initial.copy(availableRequests = available),
                    config       = config,
                    dependencies = dependencies,
                    logic        = logic,
                    ids          = ids,
                    discovery    = Some(version),
                  )
                )
    finally logic.closeUninterruptibly()

  /** Drains `outgoing` onto the socket until the channel closes or the transport fails. */
  private def writerLoop(
    transport: ObsTransport,
    outgoing:  Channel[WireMessage],
    logic:     ActorRef[SessionLogic],
  ): Unit =
    failOnDefect(logic = logic, stage = "send"):
      var running = true
      while running do
        outgoing.receiveOrClosed() match
          case message: WireMessage =>
            if logic.ask(_.canSend(message = message)) then
              encode(message = message) match
                case Left(error) =>
                  // Unencodable payload: nothing reached the socket, so only this request fails.
                  logic.ask(_.sendRejected(message = message, error = error))
                case Right(encoded) =>
                  transport.send(text = encoded) match
                    case Left(error: ObsError.MessageTooLarge) =>
                      // Deterministic local rejection: nothing reached the socket, so only the
                      // offending request or batch fails and the session keeps running.
                      logic.ask(_.sendRejected(message = message, error = error))
                    case Left(error) =>
                      logic.ask(_.fail(error = error))
                      running = false
                    case Right(_) =>
                      val bytes = Utf8.recordedLength(encodedBytes = Utf8.encodedLength(text = encoded))
                      logic.ask(_.traffic(direction = TrafficDirection.Sent, bytes = bytes))
          case _: ChannelClosed => running = false

  /** The only encode failure is an unpaired UTF-16 surrogate. The fixed message never echoes payload text. */
  private def encode(message: WireMessage): Either[ObsError, String] =
    try Right(Protocol.encode(message = message))
    catch
      case _: JsonWriterException =>
        Left(ObsError.InvalidRequest(path = "$", message = "String contains an unpaired UTF-16 surrogate"))

  /** Feeds inbound frames to the session actor until the transport fails or the actor stops reading. */
  private def readerLoop(transport: ObsTransport, config: ObsConfig, logic: ActorRef[SessionLogic]): Unit =
    failOnDefect(logic = logic, stage = "receive"):
      var running = true
      while running do
        transport.receive() match
          case Left(error) =>
            logic.ask(_.transportFailed(error = error))
            running = false
          case Right(text) =>
            // One actor round-trip per frame: byte accounting rides along with the decode outcome.
            val decoded =
              Protocol.decode(text = text, maxBytes = config.maxMessageBytes).left.map(SessionWire.malformed)
            val bytes = Utf8.recordedLength(encodedBytes = Utf8.encodedLength(text = text))
            running = logic.ask(_.received(bytes = bytes, decoded = decoded))

  /** A defect in a transport loop is a client bug, not a retryable transport fault. Keep the cause's class name for
    * diagnosis; its message may carry peer data and is never rendered.
    */
  private def failOnDefect(logic: ActorRef[SessionLogic], stage: String)(loop: => Unit): Unit =
    try loop
    catch
      case NonFatal(cause) =>
        logic.ask(
          _.fail(error =
            ObsError.InternalError(message = s"Transport $stage defect: ${Defect.describe(cause = cause)}")
          )
        )

  private def parseAvailableRequests(version: JsonObject): Either[ObsError, Set[String]] =
    version
      .array(name = "availableRequests")
      .left
      .map(SessionWire.malformed)
      .flatMap: values =>
        values.foldLeft[Either[ObsError, Set[String]]](Right(Set.empty)):
          case (acc, JsonValue.Str(value)) => acc.map(_ + value)
          case (_, _)                      =>
            Left(ObsError.MalformedPayload(path = "availableRequests", message = "Expected request names"))

  // An interrupted blocked receive leaves Identified buffered, and a receive that completed but lost the deadline race
  // is recovered by TimedTake. This last poll catches a value queued after the receive was interrupted.
  private[client] def identifiedOrTimeout(
    identified: Channel[Either[ObsError, ConnectionMetadata]]
  ): Either[ObsError, ConnectionMetadata] =
    identified.tryReceive().getOrElse(Left(ObsError.Timeout(operation = "handshake")))
