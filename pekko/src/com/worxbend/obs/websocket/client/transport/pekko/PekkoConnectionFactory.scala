package com.worxbend.obs.websocket.client.transport.pekko

import org.apache.pekko.{Done, NotUsed}
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.{ClientTransport, Http}
import org.apache.pekko.http.scaladsl.model.{HttpRequest, HttpResponse}
import org.apache.pekko.http.scaladsl.model.ws.{
  BinaryMessage,
  Message,
  TextMessage,
  WebSocketRequest,
  WebSocketUpgradeResponse,
}
import org.apache.pekko.http.scaladsl.settings.{ClientConnectionSettings, ConnectionPoolSettings}
import org.apache.pekko.stream.{KillSwitches, Materializer, SharedKillSwitch}
import org.apache.pekko.stream.scaladsl.{Flow, Keep, Sink, Source}
import org.apache.pekko.util.ByteString
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.*
import scala.util.Success
import sttp.capabilities.pekko.PekkoStreams
import sttp.client4.{BackendOptions, WebSocketStreamBackend}
import sttp.client4.pekkohttp.{PekkoHttpBackend, PekkoHttpClient}

/** Call [[create]] once per connection and never share the returned [[Connection]] across connections, actor systems
  * or backends: its kill switch and termination promise belong to exactly one connection. The switch sits at the byte
  * transport, below HTTP/TLS/WebSocket close handling. Failing both directions reaches Pekko TCP's Abort path rather
  * than waiting for the peer's WebSocket Close reply. A shared switch remembers abort even before late
  * materialization.
  */
private[pekko] object PekkoConnectionFactory:
  final case class Connection(
    backend:     WebSocketStreamBackend[Future, PekkoStreams],
    abort:       () => Unit,
    awaitClosed: () => Unit,
  )

  /** `maxMessageBytes` bounds how much of each inbound streamed message is buffered before sttp aggregates it. */
  def create(system: ActorSystem, connectionTimeout: FiniteDuration, maxMessageBytes: Int): Connection =
    val kill    = KillSwitches.shared("obs-websocket-connection")
    val closed  = Promise[Done]()
    val http    = new AbortableClient(system = system, kill = kill, closed = closed, maxMessageBytes = maxMessageBytes)
    val backend = PekkoHttpBackend.usingClient(
      actorSystem = system,
      options     = BackendOptions.Default.connectionTimeout(connectionTimeout),
      http        = http,
    )
    Connection(
      backend     = backend,
      abort       = () => kill.abort(new java.io.IOException("WebSocket connection aborted")),
      awaitClosed = () => awaitTermination(termination = closed.future),
    )

  /** Binary-compatibility forwarder: 0.3.0 published this package-private member as public bytecode. It keeps the
    * 0.3.0 behavior of unbounded inbound buffering.
    */
  def create(system: ActorSystem, connectionTimeout: FiniteDuration): Connection =
    create(system = system, connectionTimeout = connectionTimeout, maxMessageBytes = Int.MaxValue)

  /** sttp aggregates each streamed message without a bound (a quadratic string fold), before the shared loop can check
    * `maxMessageBytes`. This stage aggregates first and retains at most `maxMessageBytes + 1` chars, draining the rest
    * unstored. Each char encodes to at least one UTF-8 byte (a split surrogate still counts as at least one), so a
    * truncated message still exceeds the byte limit and fails exactly as the full one would; messages within the
    * limit pass unchanged. A streamed binary message is drained to an empty one, which still fails as unsupported.
    * `mapAsync(1)` consumes each substream before pulling the next message, as pekko-http requires.
    */
  private[pekko] def boundIncoming(maxMessageBytes: Int)(using Materializer): Flow[Message, Message, NotUsed] =
    Flow[Message].mapAsync(parallelism = 1):
      case strict: (TextMessage.Strict | BinaryMessage.Strict) => Future.successful(strict)
      case text: TextMessage     => boundedText(chunks = text.textStream, maxMessageBytes = maxMessageBytes)
      case binary: BinaryMessage => drainedBinary(chunks = binary.dataStream)

  private def boundedText(chunks: Source[String, ?], maxMessageBytes: Int)(using Materializer): Future[Message] =
    val retainedChars = maxMessageBytes.toLong + 1
    chunks
      .runFold(new java.lang.StringBuilder)((retained, chunk) =>
        appendWithin(retained = retained, chunk = chunk, retainedChars = retainedChars)
      )
      .map(retained => TextMessage.Strict(retained.toString))(using ExecutionContext.parasitic)

  /** Long arithmetic keeps the `Int.MaxValue` limit of the compatibility forwarder from overflowing. */
  private def appendWithin(
    retained:      java.lang.StringBuilder,
    chunk:         String,
    retainedChars: Long,
  ): java.lang.StringBuilder =
    val room = math.min(chunk.length.toLong, retainedChars - retained.length).toInt
    retained.append(chunk, 0, room)

  private def drainedBinary(chunks: Source[ByteString, ?])(using Materializer): Future[Message] =
    chunks.runWith(Sink.ignore).map(_ => BinaryMessage.Strict(ByteString.empty))(using ExecutionContext.parasitic)

  /** Close needs termination, not its outcome: a failed stream must not escape Close as an unmapped exception. The
    * wait stays interruptible.
    */
  private[pekko] def awaitTermination(termination: Future[Done]): Unit =
    val _ = PekkoRunner.await(future = termination.transform(_ => Success(Done))(using ExecutionContext.parasitic))

  final private class AbortableClient(
    system:          ActorSystem,
    kill:            SharedKillSwitch,
    closed:          Promise[Done],
    maxMessageBytes: Int,
  ) extends PekkoHttpClient:
    /** Binary-compatibility forwarder for the 0.3.0 constructor; keeps unbounded inbound buffering. */
    def this(system: ActorSystem, kill: SharedKillSwitch, closed: Promise[Done]) =
      this(system = system, kill = kill, closed = closed, maxMessageBytes = Int.MaxValue)

    private val delegate = PekkoHttpClient.default(system, None, None)
    private val http     = Http(system)

    override def singleRequest(request: HttpRequest, settings: ConnectionPoolSettings): Future[HttpResponse] =
      delegate.singleRequest(request, settings)

    override def singleWebsocketRequest[A](
      request:    WebSocketRequest,
      clientFlow: Flow[Message, Message, A],
      settings:   ClientConnectionSettings,
    )(using ec: ExecutionContext, mat: Materializer): Future[(WebSocketUpgradeResponse, A)] =
      // Wrap the resolved transport AFTER sttp applies proxy options, preserving proxy and TLS behavior.
      // This is Pekko 1.4.0 singleWebSocketRequest's materialization with an incoming WebSocket completion watcher.
      // Watching TCP alone would wait for peer FIN even after the WebSocket Close exchange has finished.
      val (upgrade, result) = http
        .webSocketClientFlow(
          request,
          settings = settings
            .withIdleTimeout(Duration.Inf)
            .withTransport(new AbortableTransport(delegate = settings.transport, kill = kill)),
        )
        .watchTermination(): (upgrade, done) =>
          val _ = closed.completeWith(done)
          upgrade
        .via(boundIncoming(maxMessageBytes = maxMessageBytes))
        .joinMat(clientFlow)(Keep.both)
        .run()
      upgrade.map(response => (response, result))

  final private class AbortableTransport(
    delegate: ClientTransport,
    kill:     SharedKillSwitch,
  ) extends ClientTransport:
    override def connectTo(host: String, port: Int, settings: ClientConnectionSettings)(
      using system: ActorSystem
    ): Flow[ByteString, ByteString, Future[Http.OutgoingConnection]] =
      Flow.fromGraph(kill.flow[ByteString])
        .viaMat(delegate.connectTo(host, port, settings))(Keep.right)
        .via(kill.flow[ByteString])
