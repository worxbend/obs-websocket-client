package com.worxbend.obs.websocket.client

import com.worxbend.obs.websocket.client.protocol.{Event, EventSelector, JsonObject, RawRequest, Request, RequestApi}
import com.worxbend.obs.websocket.client.SessionActor.{askOrClosed, closeUninterruptibly}
import com.worxbend.obs.websocket.client.util.TimedTake
import ox.channels.{ActorRef, Channel}
import ox.{sleep, uninterruptible}
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration.FiniteDuration

/** A live, identified connection to one OBS server. The session belongs to the `ObsClient.withTransport` callback and
  * is closed when that scope exits; do not leak it. All methods are thread-safe — calls serialize through the session
  * actor — and report expected failures as `Left(ObsError)` rather than throwing.
  */
final class ObsSession private[client] (
  /** The identified server's version, the negotiated RPC version, and the discovered `availableRequests` that typed
    * requests are checked against (`ObsError.UnsupportedRequest`).
    */
  val metadata: ConnectionMetadata,
  config:       ObsConfig,
  dependencies: SessionDependencies,
  logic:        ActorRef[SessionLogic],
  ids:          CorrelationIds = new CorrelationIds,
  /** Immutable raw GetVersion discovery for this generation; unavailable only to the internal provisional facade. */
  val discovery: Option[JsonObject] = None,
) extends RequestApi[ObsError]:
  private val exchanges = new RequestExchange(config = config, dependencies = dependencies, logic = logic, ids = ids)
  private def ask[A](f: SessionLogic => Either[ObsError, A]): Either[ObsError, A] = logic.askOrClosed(f)

  /** Best-effort bookkeeping tell; see [[SessionActor.tellSafely]]. */
  private[client] def tellSafely(f: SessionLogic => Unit): Unit = SessionActor.tellSafely(logic)(f)

  /** Typed catalog request. A request type absent from the discovered capability set is rejected locally with
    * [[ObsError.UnsupportedRequest]]; an empty capability set therefore rejects every typed request. `RawRequest`
    * bypasses this check so vendor extensions and requests newer than the pinned catalog can reach the server.
    *
    * A returned [[ObsError.Timeout]] is ambiguous once the request reached the wire: the server may already have
    * executed a mutation. Batches surface this explicitly as [[ObsError.AmbiguousBatchOutcome]]; single requests return
    * the bare timeout. A session-fatal error received while the request was in flight leaves the outcome ambiguous in
    * the same way.
    */
  def request[A](request: Request[A]): Either[ObsError, A] = requestEnvelope(request = request).flatMap(_.decoded)

  /** As [[request]], with a per-call [[RequestOptions]] override (e.g. a custom timeout budget). */
  def request[A](request: Request[A], options: RequestOptions): Either[ObsError, A] =
    requestEnvelope(request = request, options = options).flatMap(_.decoded)

  /** Domain facades sharing one per-operation budget configuration. */
  def withOptions(options: RequestOptions): RequestApi[ObsError] = new RequestApi[ObsError]:
    def request[A](value: Request[A]): Either[ObsError, A] = ObsSession.this.request(request = value, options = options)

  /** As [[request]], but returns a [[ResponseEnvelope]] retaining the raw response JSON alongside the decoded value,
    * so callers can inspect fields the typed catalog does not model.
    */
  def requestEnvelope[A](
    request: Request[A],
    options: RequestOptions = RequestOptions(),
  ): Either[ObsError, ResponseEnvelope[A]] =
    prepare(request = request)
      .flatMap(prepared => executePrepared(request = request, prepared = prepared, options = options))

  private def prepare(request: Request[?]): Either[ObsError, PreparedRequest] =
    PreparedRequest.from(request = request, available = metadata.availableRequests)

  private def executePrepared[A](
    request:  Request[A],
    prepared: PreparedRequest,
    options:  RequestOptions,
  ): Either[ObsError, ResponseEnvelope[A]] =
    rawRequest(requestType = prepared.requestType, data = prepared.data, options = options).map: raw =>
      ResponseEnvelope(raw = raw, decoded = request.decodeResponse(data = raw).left.map(SessionWire.malformed))

  /** Retry only explicit NotReady (207), only for the reviewed read catalog, within one total budget.
    *
    * Returns `Left(ObsError.InvalidConfiguration)` for a `RawRequest`, a request type outside
    * [[ReadinessPolicy.supportedRequests]], an invalid `policy`, or a non-positive timeout; capability and payload
    * checks run first, as for [[request]]. Exhausting the total budget returns `ObsError.Timeout` whose `operation` is
    * the request type.
    */
  def requestWhenReady[A](
    request: Request[A],
    policy:  ReadinessPolicy = ReadinessPolicy(),
    options: RequestOptions = RequestOptions(),
  ): Either[ObsError, A] =
    request match
      case _: RawRequest => Left(ReadinessPolicy.unsupportedRequest)
      case _             =>
        for
          prepared <- prepare(request = request)
          _        <-
            if ReadinessPolicy.supportedRequests.contains(prepared.requestType) then Right(())
            else Left(ReadinessPolicy.unsupportedRequest)
          _      <- policy.validate
          budget <- options.deadline(default = config.requestTimeout)
          result <- retryReadyWithin(budget = budget, policy = policy, operation = prepared.requestType)(run =
                      executePrepared(request = request, prepared = prepared, options = options).flatMap(_.decoded)
                    )
        yield result

  /** The final facade for this generation: same actor and correlation ids, with the discovered capability set. */
  private[client] def discovered(version: JsonObject, available: Set[String]): ObsSession =
    new ObsSession(
      metadata     = metadata.copy(availableRequests = available),
      config       = config,
      dependencies = dependencies,
      logic        = logic,
      ids          = ids,
      discovery    = Some(version),
    )

  private[client] def discoverVersion: Either[ObsError, JsonObject] = config.readiness match
    case None         => rawRequest(requestType = "GetVersion")
    case Some(policy) =>
      retryReadyWithin(budget = config.requestTimeout, policy = policy, operation = "GetVersion")(run =
        rawRequest(requestType = "GetVersion")
      )

  /** Readiness retries under one total budget; exhausting the budget is a timeout of `operation`. */
  private def retryReadyWithin[A](budget: FiniteDuration, policy: ReadinessPolicy, operation: String)(
    run: => Either[ObsError, A]
  ): Either[ObsError, A] =
    val outcome = TimedTake.within(timeout = budget)(take = retryReady(policy = policy)(run = run))
    outcome.getOrElse(Left(ObsError.Timeout(operation = operation)))

  private def retryReady[A](policy: ReadinessPolicy)(run: => Either[ObsError, A]): Either[ObsError, A] =
    var result   = run
    var attempts = 1
    while attempts < policy.maxAttempts && ReadinessPolicy.isRetryable(result = result) do
      sleep(policy.delay)
      result = run
      attempts += 1
    result

  /** Escape hatch for vendor extensions and requests newer than the pinned catalog. A returned [[ObsError.Timeout]]
    * after the request reached the wire is ambiguous: the server may already have executed a mutation. A session-fatal
    * error received while the request was in flight is ambiguous in the same way.
    */
  def rawRequest(
    requestType: String,
    data:        JsonObject = JsonObject.empty,
    options:     RequestOptions = RequestOptions(),
  ): Either[ObsError, JsonObject] =
    exchanges.run(requestType = requestType, responseOpcode = SessionWire.Op.RequestResponse, options = options): id =>
      SessionWire.request(requestType = requestType, id = id, data = data)

  /** Queue a server subscription change. Success means queued; the uncorrelated Identified acknowledgement is validated
    * asynchronously while the session remains ready.
    */
  def reidentify(subscriptions: EventSubscriptions): Either[ObsError, Unit] =
    ask(f = _.reidentify(mask = subscriptions))

  /** Observation hook for tests: reidentify acknowledgements the server has not sent yet. Not public API. */
  private[client] def pendingReidentifyAcks: Either[ObsError, Int] = ask(s => Right(s.pendingReidentifyAcks))

  /** Each subscriber receives future matching events independently. The callback and all event consumption run on the
    * calling thread. An empty `eventTypes` set means every event type. Filtering is local: it only sees events the
    * server sends under the Identify/[[reidentify]] [[EventSubscriptions]] mask.
    */
  def withEvents[A](eventTypes: Set[String] = Set.empty, policy: OverflowPolicy = OverflowPolicy.Fail)(
    use: ObsSubscription => A
  ): Either[ObsError, A] =
    subscribe(eventTypes = eventTypes, policy = policy, representation = EventRepresentation.Typed)(use = use)

  /** Typed view of one event type selected by `selector`; uses the `Fail` overflow policy. */
  def withEvents[E <: Event, A](selector: EventSelector[E])(use: TypedObsSubscription[E] => A): Either[ObsError, A] =
    withEvents(selector = selector, policy = OverflowPolicy.Fail)(use = use)

  /** As above, with an explicit overflow policy for the shared event queue. */
  def withEvents[E <: Event, A](selector: EventSelector[E], policy: OverflowPolicy)(
    use: TypedObsSubscription[E] => A
  ): Either[ObsError, A] =
    subscribe(eventTypes = Set(selector.eventType), policy = policy, representation = EventRepresentation.Typed)(
      source => use(new TypedObsSubscription(source = source, selector = selector))
    )

  /** Preserve all event payload fields, including unknown additions to a known event type. Events arrive as
    * `UnknownEvent`, the same representation unknown event types receive under [[withEvents]]. `eventTypes` and the
    * subscription mask behave as in [[withEvents]].
    */
  def withRawEvents[A](eventTypes: Set[String] = Set.empty, policy: OverflowPolicy = OverflowPolicy.Fail)(
    use: ObsSubscription => A
  ): Either[ObsError, A] =
    subscribe(eventTypes = eventTypes, policy = policy, representation = EventRepresentation.Raw)(use = use)

  private def subscribe[A](eventTypes: Set[String], policy: OverflowPolicy, representation: EventRepresentation)(
    use: ObsSubscription => A
  ): Either[ObsError, A] =
    withRegistration[Event, A](capacity = config.subscriptionCapacity)(register =
      (id, channel, dropped) =>
        _.subscribe(
          id             = id,
          channel        = channel,
          types          = eventTypes,
          policy         = policy,
          representation = representation,
          dropped        = dropped,
        )
    )(unregister = (id, channel) => _.unsubscribe(id = id, owner = channel)): (channel, dropped) =>
      use(new ObsSubscription(channel = channel, losses = () => dropped.get(), nanoTime = dependencies.nanoTime))

  /** Scoped actor registration shared by event and diagnostic subscriptions: allocate an id, a bounded channel and its
    * drop counter, register them, run `use`, and always unregister on exit — even when registration was refused.
    */
  private def withRegistration[T, A](capacity: Int)(
    register: (String, Channel[T], AtomicLong) => SessionLogic => Either[ObsError, Unit]
  )(unregister: (String, Channel[T]) => SessionLogic => Unit)(use: (Channel[T], AtomicLong) => A): Either[ObsError, A] =
    // Seeds are not wire IDs: a repeated seed must still yield a unique subscription key.
    ids.next(seed = dependencies.nextRequestId()).flatMap: id =>
      val channel = Channel.buffered[T](capacity)
      val dropped = new AtomicLong(0L)
      try ask(f = register(id, channel, dropped)).map(_ => use(channel, dropped))
      finally uninterruptible(tellSafely(f = unregister(id, channel)))

  /** Execute heterogeneous requests, preserving raw response data and each submitted position. Typed entries are
    * capability-checked like [[request]]; `RawRequest` entries bypass that check.
    *
    * Empty `requests` returns `Right(Vector.empty)` and sends nothing. The first preparation failure
    * (`ObsError.UnsupportedRequest` or `ObsError.InvalidRequest`) rejects the whole batch before anything is sent. A
    * timeout or session-ending failure after the batch may have been admitted surfaces as
    * `ObsError.AmbiguousBatchOutcome`: the server may have run some entries.
    */
  def batch(
    requests:      Vector[Request[?]],
    execution:     BatchExecution = BatchExecution.SerialRealtime,
    failurePolicy: BatchFailurePolicy = BatchFailurePolicy.Continue,
    options:       RequestOptions = RequestOptions(),
  ): Either[ObsError, Vector[BatchResult]] =
    if requests.isEmpty then Right(Vector.empty)
    else if execution == BatchExecution.Parallel then
      Left(
        ObsError.InvalidConfiguration(message =
          "Parallel batches cannot safely correlate results on supported OBS servers"
        )
      )
    else
      prepareBatch(requests = requests).flatMap: snapshots =>
        executeBatch(
          snapshots     = snapshots,
          execution     = execution,
          failurePolicy = failurePolicy,
          options       = options,
        )

  private def prepareBatch(requests: Vector[Request[?]]): Either[ObsError, Vector[PreparedRequest]] =
    requests.foldLeft[Either[ObsError, Vector[PreparedRequest]]](Right(Vector.empty)): (acc, request) =>
      acc.flatMap(values => prepare(request = request).map(values :+ _))

  private def executeBatch(
    snapshots:     Vector[PreparedRequest],
    execution:     BatchExecution,
    failurePolicy: BatchFailurePolicy,
    options:       RequestOptions,
  ): Either[ObsError, Vector[BatchResult]] =
    // Known admission rejection is unambiguous. Canceled admission acknowledgements can race queued work,
    // so the exchange conservatively wraps failures whenever admission may already have happened.
    val response =
      exchanges.run(
        requestType      = "RequestBatch",
        responseOpcode   = SessionWire.Op.RequestBatchResponse,
        options          = options,
        postRegistration = ObsError.AmbiguousBatchOutcome(_),
      ): id =>
        SessionWire.requestBatch(
          id            = id,
          failurePolicy = failurePolicy,
          execution     = execution,
          entries       = snapshots.map(_.batchEntry),
        )
    response.flatMap(BatchWire.decode(_, requests = snapshots, policy = failurePolicy))

  /** Typed form of [[batch]] with the same error contract; results come back in tuple order.
    *
    * Example: typedBatch((BatchCall(GetVersion()), BatchCall(GetSceneList()))).
    */
  def typedBatch[Calls <: Tuple](
    calls:         Calls,
    execution:     BatchExecution = BatchExecution.SerialRealtime,
    failurePolicy: BatchFailurePolicy = BatchFailurePolicy.Continue,
    options:       RequestOptions = RequestOptions(),
  )(using codec: BatchCodec[Calls]): Either[ObsError, BatchResults[Calls]] =
    batch(
      requests      = codec.requests(calls = calls),
      execution     = execution,
      failurePolicy = failurePolicy,
      options       = options,
    ).map(codec.decode(calls = calls, _))

  /** Session lifetime counters include identification and capability discovery; bytes are logical UTF-8 JSON. */
  def statistics: Either[ObsError, SessionStats] = ask(s => Right(s.statistics))

  /** Scoped stream of session diagnostics (traffic, request outcomes, state changes), bounded at `capacity`; a slow
    * consumer drops records.
    */
  def withDiagnostics[A](capacity: Int = 128)(use: ObsDiagnosticsSubscription => A): Either[ObsError, A] =
    if capacity <= 0 then Left(ObsError.InvalidConfiguration(message = "Diagnostic capacity must be positive"))
    else
      withRegistration[SessionDiagnostic, A](capacity = capacity)(register =
        (id, channel, dropped) => _.subscribeDiagnostics(id = id, channel = channel, dropped = dropped)
      )(unregister = (id, channel) => _.unsubscribeDiagnostics(id = id, owner = channel)): (channel, dropped) =>
        use(new ObsDiagnosticsSubscription(channel = channel, losses = () => dropped.get()))

  /** The current connection phase, for observing lifecycle transitions without subscribing to diagnostics. */
  def state: Either[ObsError, ConnectionState] = ask(s => Right(s.phase))

  /** Completes all outstanding requests and subscriptions immediately. Uninterruptible so a close in flight cannot be
    * silently lost when the caller is interrupted. Even on this clean close, event subscriptions end at once and drop
    * events still buffered, while diagnostic subscriptions drain their buffer before ending.
    */
  def close(): Unit = logic.closeUninterruptibly()
