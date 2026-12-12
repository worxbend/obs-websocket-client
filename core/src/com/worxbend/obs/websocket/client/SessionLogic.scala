package com.worxbend.obs.websocket.client

import com.worxbend.obs.websocket.client.protocol.*
import com.worxbend.obs.websocket.client.SessionWire.malformed
import ox.channels.{Channel, ChannelClosed}
import ox.discard
import java.util.concurrent.atomic.AtomicLong

/** Mutable state is confined exclusively to an Ox Actor. No user callbacks run here. */
final private[client] class SessionLogic(
  config:                 ObsConfig,
  authenticationPassword: Option[String],
  outgoing:               Channel[WireMessage],
  identified:             Channel[Either[ObsError, ConnectionMetadata]],
):
  private case class Pending(
    requestType: String,
    opcode:      Int,
    message:     WireMessage,
    reply:       Channel[Either[ObsError, JsonObject]],
  )
  private case class Subscriber(
    channel:        Channel[Event],
    types:          Set[String],
    policy:         OverflowPolicy,
    dropped:        AtomicLong,
    representation: EventRepresentation,
  )
  private case class State(
    phase:          ConnectionState = ConnectionState.AwaitingHello,
    version:        String = "",
    reidentifyAcks: Int = 0,
    failure:        Option[ObsError] = None,
    pending:        Map[String, Pending] = Map.empty,
    subscribers:    Map[String, Subscriber] = Map.empty,
    diagnostics:    DiagnosticRegistry = DiagnosticRegistry(),
  )
  final private class Counters:
    private var sentMessages: Long        = 0L
    private var sentBytes: Long           = 0L
    private var receivedMessages: Long    = 0L
    private var receivedBytes: Long       = 0L
    private var completedRequests: Long   = 0L
    private var failedRequests: Long      = 0L
    private var receivedEvents: Long      = 0L
    private var requestElapsedNanos: Long = 0L

    def recordTraffic(direction: TrafficDirection, bytes: Int): Unit = direction match
      case TrafficDirection.Sent =>
        sentMessages += 1L
        sentBytes += bytes
      case TrafficDirection.Received =>
        receivedMessages += 1L
        receivedBytes += bytes

    def recordRequestFinished(elapsedNanos: Long, outcome: DiagnosticOutcome): Unit =
      completedRequests += 1L
      failedRequests += (if outcome == DiagnosticOutcome.Succeeded then 0L else 1L)
      requestElapsedNanos += elapsedNanos

    def recordEvent(): Unit =
      receivedEvents += 1L

    def snapshot: SessionStats =
      SessionStats(
        sentMessages        = sentMessages,
        sentBytes           = sentBytes,
        receivedMessages    = receivedMessages,
        receivedBytes       = receivedBytes,
        completedRequests   = completedRequests,
        failedRequests      = failedRequests,
        receivedEvents      = receivedEvents,
        requestElapsedNanos = requestElapsedNanos,
      )

  private var state = State()
  // Only field initializers read authenticationPassword, so the constructor parameter is not retained as a field. The
  // copy below lives until the Identify message is built and then drops, keeping the plaintext out of long-lived state.
  private val credentialsExposed: Boolean      = config.plaintextCredentialsExposed(password = authenticationPassword)
  private var identifyPassword: Option[String] = authenticationPassword
  // Actor-confined counters avoid per-frame and per-event SessionStats copies.
  private val counters = new Counters

  def phase: ConnectionState = state.phase

  /** Reidentify acknowledgements still awaited from the server. */
  def pendingReidentifyAcks: Int = state.reidentifyAcks

  def transition(to: ConnectionState): Unit =
    ConnectionState.transition(from = state.phase, to = to) match
      case Right(next) =>
        state = state.copy(phase = next)
        publish(event = SessionDiagnostic.StateChanged(state = next))
      case Left(error) => fail(error = error)

  def fail(error: ObsError): Unit =
    if state.failure.isEmpty then
      val terminal = if error == ObsError.Closed then ConnectionState.Closed else ConnectionState.Failed
      publish(event = SessionDiagnostic.StateChanged(state = terminal))
      // Observers learn the concrete failure exactly like event subscribers do; a clean close completes them silently.
      if error == ObsError.Closed then state.diagnostics.close()
      else state.diagnostics.fail(error = error)
      state.pending.values.foreach(pending =>
        pending.reply.trySend(Left(pendingFailure(pending = pending, error = error))).discard
      )
      state.subscribers.values.foreach(_.channel.errorOrClosed(SessionTerminated(error = error)).discard)
      identified.trySendOrClosed(Left(error)).discard
      outgoing.errorOrClosed(SessionTerminated(error = error)).discard
      // Terminal phases are entered directly from any phase; the transition table is deliberately not consulted.
      state = state.copy(
        phase       = terminal,
        failure     = Some(error),
        pending     = Map.empty,
        subscribers = Map.empty,
      )

  /** An admitted batch may have run some entries before the session ended, so its failure is always ambiguous. */
  private def pendingFailure(pending: Pending, error: ObsError): ObsError =
    if pending.opcode == SessionWire.Op.RequestBatchResponse then ObsError.AmbiguousBatchOutcome(cause = error)
    else error

  def close(): Unit =
    // fail is idempotent, so a prior failure keeps Failed visible; the guard only skips a redundant call.
    if state.phase != ConnectionState.Closed then fail(error = ObsError.Closed)

  /** Whether the session reached Closed or Failed. fail is the only path into those phases (transition is only asked
    * for Identifying and Ready) and always sets failure in the same step, so failure alone decides it.
    */
  private def terminated: Boolean = state.failure.nonEmpty

  def statistics: SessionStats = counters.snapshot

  private def publish(event: => SessionDiagnostic): Unit =
    if state.diagnostics.entries.nonEmpty then state.diagnostics.publish(event = event)

  def traffic(direction: TrafficDirection, bytes: Int): Unit =
    counters.recordTraffic(direction = direction, bytes = bytes)
    publish(event                    = SessionDiagnostic.Traffic(direction = direction, bytes = bytes))

  /** A transport-level receive failure carries no frame bytes: classify the close code, then fail the session. */
  def transportFailed(error: ObsError): Unit =
    fail(error = SessionHandshake.classifyClose(error = error, phase = state.phase))

  /** One inbound frame in a single invocation: account its bytes, then process the decode outcome. Returns whether the
    * reader should keep consuming frames.
    */
  def received(bytes: Int, decoded: Either[ObsError, WireMessage]): Boolean =
    traffic(direction = TrafficDirection.Received, bytes = bytes)
    decoded match
      case Right(message) => incoming(message = message)
      case Left(error)    =>
        // Decode failures are local MalformedPayload/MessageTooLarge; only transport receive failures carry close
        // codes, and transportFailed classifies those.
        fail(error = error)
        false

  def requestFinished(requestType: String, id: String, elapsedNanos: Long, outcome: DiagnosticOutcome): Unit =
    counters.recordRequestFinished(elapsedNanos = elapsedNanos, outcome = outcome)
    publish(event                               =
      SessionDiagnostic.RequestFinished(
        requestType  = requestType,
        requestId    = id,
        elapsedNanos = elapsedNanos,
        outcome      = outcome,
      )
    )

  def subscribeDiagnostics(
    id:      String,
    channel: Channel[SessionDiagnostic],
    dropped: AtomicLong,
  ): Either[ObsError, Unit] =
    requireReady.flatMap: _ =>
      if state.diagnostics.contains(id = id) then
        Left(ObsError.InternalError(message = "Duplicate diagnostic subscription ID"))
      else
        state = state.copy(diagnostics = state.diagnostics.added(id = id, channel = channel, dropped = dropped))
        greetPlaintextCredentials(channel = channel)
        Right(())

  /** Diagnostics observe future records only, and plaintext-credentials exposure is constant for the session's
    * lifetime, so the notice greets each new subscriber directly instead of being published into the stream. The fresh
    * channels handed out by ObsSession.withDiagnostics always accept it.
    */
  private def greetPlaintextCredentials(channel: Channel[SessionDiagnostic]): Unit =
    if credentialsExposed then
      channel.trySendOrClosed(SessionDiagnostic.PlaintextCredentials).discard

  def unsubscribeDiagnostics(id: String, owner: Channel[SessionDiagnostic]): Unit =
    state.diagnostics.removed(id = id, owner = owner).foreach: next =>
      owner.doneOrClosed().discard
      state = state.copy(diagnostics = next)

  /** The error a non-ready session reports; read at call time. */
  private def terminalError: ObsError = state.failure.getOrElse(ObsError.Closed)

  /** Admission guard shared by every operation that needs an identified session. */
  private def requireReady: Either[ObsError, Unit] =
    if state.phase == ConnectionState.Ready then Right(()) else Left(terminalError)

  private def queue(message: WireMessage): Either[ObsError, Unit] =
    outgoing.trySendOrClosed(message) match
      case true             => Right(())
      case false            => Left(ObsError.Overflow(resource = "outgoing queue"))
      case _: ChannelClosed => Left(terminalError)

  def register(
    id:          String,
    requestType: String,
    opcode:      Int,
    message:     WireMessage,
    reply:       Channel[Either[ObsError, JsonObject]],
  ): Either[ObsError, Unit] =
    requireReady.flatMap: _ =>
      if state.pending.contains(id) then
        Left(ObsError.InternalError(message = "Request ID generator produced a duplicate ID"))
      else if state.pending.size >= config.maxInFlight then Left(ObsError.Overflow(resource = "in-flight requests"))
      else
        state = state.copy(pending =
          state.pending.updated(
            id,
            Pending(requestType = requestType, opcode = opcode, message = message, reply = reply),
          )
        )
        queue(message = message) match
          case left @ Left(_) =>
            cancel(id = id, owner = reply)
            left
          case right => right

  def cancel(id: String, owner: Channel[Either[ObsError, JsonObject]]): Unit =
    if state.pending.get(id).exists(_.reply eq owner) then state = state.copy(pending = state.pending - id)

  /** A queued request that timed out before the writer claimed it must not be sent. */
  def canSend(message: WireMessage): Boolean =
    !terminated && (!isCorrelated(message = message) || pendingFor(message = message).nonEmpty)

  /** A deterministic local send rejection completes only the affected request; the session stays alive. A message
    * that is not a request or batch fails the session, since Identify or Reidentify cannot be recovered. A request
    * whose id is unreadable or no longer pending is ignored.
    */
  def sendRejected(message: WireMessage, error: ObsError): Unit =
    if !isCorrelated(message = message) then fail(error = error)
    else
      pendingFor(message = message).foreach: (id, pending) =>
        state = state.copy(pending = state.pending - id)
        pending.reply.trySend(Left(error)).discard

  /** The pending entry that owns this exact message, matched by identity so a stale message cannot claim a reused id. */
  private def pendingFor(message: WireMessage): Option[(String, Pending)] =
    message.data
      .string(name = SessionWire.RequestIdField)
      .toOption
      .flatMap(id => state.pending.get(id).filter(_.message eq message).map(id -> _))

  /** Requests and batches carry a requestId that ties them to a pending reply. */
  private def isCorrelated(message: WireMessage): Boolean =
    message.op == SessionWire.Op.Request || message.op == SessionWire.Op.RequestBatch

  def reidentify(mask: EventSubscriptions): Either[ObsError, Unit] =
    requireReady.flatMap: _ =>
      if state.reidentifyAcks >= SessionLogic.maxReidentifyAcks then
        Left(ObsError.Overflow(resource = "reidentify acknowledgements"))
      else
        queue(message = SessionWire.reidentify(mask = mask)).map: _ =>
          state = state.copy(reidentifyAcks = state.reidentifyAcks + 1)

  def subscribe(
    id:             String,
    channel:        Channel[Event],
    types:          Set[String],
    policy:         OverflowPolicy,
    representation: EventRepresentation,
    dropped:        AtomicLong,
  ): Either[ObsError, Unit] =
    requireReady.flatMap: _ =>
      if state.subscribers.contains(id) then Left(ObsError.InternalError(message = "Duplicate subscription ID"))
      else
        state = state.copy(subscribers =
          state.subscribers.updated(
            id,
            Subscriber(
              channel        = channel,
              types          = types,
              policy         = policy,
              dropped        = dropped,
              representation = representation,
            ),
          )
        )
        Right(())

  def unsubscribe(id: String, owner: Channel[Event]): Unit =
    if state.subscribers.get(id).exists(_.channel eq owner) then
      owner.doneOrClosed().discard
      state = state.copy(subscribers = state.subscribers - id)

  /** Returns whether the reader should keep consuming frames. */
  def incoming(message: WireMessage): Boolean =
    if !terminated then
      val handled = (state.phase, message.op) match
        case (ConnectionState.AwaitingHello, SessionWire.Op.Hello)    => hello(data = message.data)
        case (ConnectionState.Identifying, SessionWire.Op.Identified) => ready(data = message.data)
        case (ConnectionState.Ready, SessionWire.Op.Identified) if state.reidentifyAcks > 0 =>
          SessionHandshake.negotiatedRpc(data = message.data).map: _ =>
            state = state.copy(reidentifyAcks = state.reidentifyAcks - 1)
        case (ConnectionState.Ready, SessionWire.Op.Event) => event(data = message.data)
        case (ConnectionState.Ready, SessionWire.Op.RequestResponse | SessionWire.Op.RequestBatchResponse) =>
          response(message = message)
        case _ => Left(ObsError.UnexpectedMessage(state = state.phase, opcode = message.op))
      handled.left.foreach(fail)
    !terminated

  private def hello(data: JsonObject): Either[ObsError, Unit] =
    val handshake = SessionHandshake.identify(
      hello         = data,
      password      = identifyPassword,
      subscriptions = config.eventSubscriptions,
    )
    identifyPassword = None
    for
      (version, identify) <- handshake
      _                   <- queue(message = identify)
    yield
      state = state.copy(version = version)
      transition(to = ConnectionState.Identifying)

  private def ready(data: JsonObject): Either[ObsError, Unit] =
    SessionHandshake.negotiatedRpc(data = data).map: rpc =>
      transition(to = ConnectionState.Ready)
      identified
        .trySend(
          Right(
            ConnectionMetadata(
              obsWebSocketVersion  = state.version,
              negotiatedRpcVersion = rpc,
              availableRequests    = Set.empty,
            )
          )
        )
        .discard

  private def response(message: WireMessage): Either[ObsError, Unit] =
    message.data
      .string(name = SessionWire.RequestIdField)
      .left
      .map(malformed)
      .flatMap: id =>
        state.pending.get(id) match
          case None          => Right(()) // duplicate or late response: never revive a completed request
          case Some(pending) => deliverResponse(id = id, pending = pending, message = message)

  private def deliverResponse(id: String, pending: Pending, message: WireMessage): Either[ObsError, Unit] =
    if pending.opcode != message.op then
      Left(ObsError.MalformedPayload(path = "op", message = "Response opcode does not match request"))
    else
      val result =
        if message.op == SessionWire.Op.RequestBatchResponse then Right(message.data)
        else SessionWire.responseData(data = message.data, expectedType = pending.requestType, id = id)
      state = state.copy(pending = state.pending - id)
      pending.reply.trySend(result).discard
      Right(())

  private def event(data: JsonObject): Either[ObsError, Unit] =
    for
      eventType <- data.string(name = "eventType").left.map(malformed)
      eventData <- SessionWire.eventData(event = data)
      decoded   <- Event.decode(eventType = eventType, data = eventData).left.map(malformed)
    yield
      counters.recordEvent()
      deliverEvent(eventType = eventType, eventData = eventData, decoded = decoded)

  private def deliverEvent(eventType: String, eventData: JsonObject, decoded: Event): Unit =
    if state.subscribers.nonEmpty then
      deliverToSubscribers(eventType = eventType, eventData = eventData, decoded = decoded)

  private def deliverToSubscribers(eventType: String, eventData: JsonObject, decoded: Event): Unit =
    var rawEvent: Option[UnknownEvent] = None
    val entries                        = state.subscribers.iterator
    while entries.hasNext do
      val (id, subscriber) = entries.next()
      if subscriber.types.isEmpty || subscriber.types.contains(eventType) then
        val delivered = subscriber.representation match
          case EventRepresentation.Typed => decoded
          case EventRepresentation.Raw   =>
            rawEvent match
              case Some(existing) => existing
              case None           =>
                val created = rawRepresentation(eventType = eventType, eventData = eventData, decoded = decoded)
                rawEvent = Some(created)
                created
        deliverToSubscriber(id = id, subscriber = subscriber, delivered = delivered)

  private def rawRepresentation(eventType: String, eventData: JsonObject, decoded: Event): UnknownEvent =
    decoded match
      case existing: UnknownEvent => existing
      case _                      => UnknownEvent(eventType = eventType, eventData = eventData)

  private def deliverToSubscriber(id: String, subscriber: Subscriber, delivered: Event): Unit =
    subscriber.channel.trySendOrClosed(delivered) match
      case true             => ()
      case false            => onFull(id = id, subscriber = subscriber, delivered = delivered)
      case _: ChannelClosed => state = state.copy(subscribers = state.subscribers - id)

  /** Apply the subscriber's overflow policy to an event its full buffer just refused. */
  private def onFull(id: String, subscriber: Subscriber, delivered: Event): Unit = subscriber.policy match
    case OverflowPolicy.Fail =>
      subscriber.channel
        .errorOrClosed(SessionTerminated(error = OverflowPolicy.SubscriptionOverflow))
        .discard
      state = state.copy(subscribers = state.subscribers - id)
    case OverflowPolicy.DropNewest =>
      subscriber.dropped.incrementAndGet().discard
    case OverflowPolicy.DropOldest =>
      val dropped = SubscriptionDelivery.replaceOldest(
        remove = () => subscriber.channel.tryReceiveOrClosed(),
        offer  = () => subscriber.channel.trySendOrClosed(delivered),
      )
      subscriber.dropped.addAndGet(dropped).discard

private[client] object SessionLogic:
  /** Reidentify acknowledgements are uncorrelated server messages, so their backlog is bounded by a dedicated constant
    * rather than the in-flight request capacity.
    */
  val maxReidentifyAcks: Int = 16
