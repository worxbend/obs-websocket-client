package com.worxbend.obs.websocket.client.transport.sttp

import com.worxbend.obs.websocket.client.transport.{JdkClientOptions, TransportErrors}
import com.worxbend.obs.websocket.client.{ObsClient, ObsConfig, ObsError, ObsSession}
import _root_.sttp.client4.{basicRequest, SttpClientException, WebSocketSyncBackend}
import _root_.sttp.client4.httpclient.HttpClientSyncBackend
import _root_.sttp.client4.ws.SyncWebSocket
import _root_.sttp.client4.ws.sync.asWebSocketUnsafe
import _root_.sttp.model.{Header, Uri}
import ox.{resourceScope, timeoutOption, uninterruptible, useInScope, ResourceScope}
import ox.either.catching
import java.net.http.{HttpClient, WebSocketHandshakeException}
import scala.annotation.tailrec
import scala.concurrent.duration.*

/** sttp entrypoints own each connection for precisely the callback's lifetime. The entrypoints are blocking and
  * direct-style: each call returns once its callback has returned and the connection is closed. Callers needing a
  * fully custom client supply their own backend through [[withBackend]]; proxy and TLS knobs for the owned JDK client
  * live in [[com.worxbend.obs.websocket.client.transport.JdkClientOptions]].
  *
  * An HTTP upgrade rejection (a non-101 response, or the JDK's handshake exception anywhere in the cause chain) surfaces
  * as `Transport("WebSocket upgrade rejected")`; any other `SttpClientException` as `Transport("WebSocket connection
  * failed")`; and an acquisition that outlasts `ObsConfig.connectionTimeout` as `Timeout("connection")`.
  */
object SttpObsClient:
  /** Create and close a private backend together with the OBS connection. Validates `config`, then `options`, then
    * parses the URI, before allocating anything; each failure is `InvalidConfiguration`. `clientOptions` is checked
    * when the owned JDK client is built, so an uninitialized `SSLContext` surfaces as `InvalidConfiguration("SSL
    * context is not initialized")` before any connection attempt. Blocks until `use` returns, then returns its result,
    * or the `ObsError` that ended the connection.
    */
  def connect[A](
    config:        ObsConfig,
    options:       SttpOptions = SttpOptions(),
    clientOptions: JdkClientOptions = JdkClientOptions(),
  )(use: ObsSession => A): Either[ObsError, A] =
    for
      valid            <- config.validate
      transportOptions <- options.validate
      uri              <- websocketUri(config = valid)
      result           <- resourceScope:
                  ownedClient(clientOptions = clientOptions, connectionTimeout = valid.connectionTimeout).flatMap:
                    client =>
                      connectValidated(
                        backend         = HttpClientSyncBackend.usingClient(client),
                        uri             = uri,
                        config          = valid,
                        abortConnection = () => client.shutdownNow(),
                        options         = transportOptions,
                      )(
                        use = use
                      )
    yield result

  /** Internal total-operation budget for the HTTP sample. Validation precedes the clock and runtime allocation.
    * Native upgrade acquisition remains shielded, but its finite deadline is clipped AFTER client construction.
    * The outer timeout clips interruptible handshake/discovery/callback work to the same deadline. Graceful Close
    * retains the separate configured shutdown grace; JDK shutdown/fork joining cannot promise a hard elapsed bound.
    */
  private[client] def connectWithin[A](
    config:        ObsConfig,
    budget:        FiniteDuration,
    options:       SttpOptions = SttpOptions(),
    clientOptions: JdkClientOptions = JdkClientOptions(),
  )(use: ObsSession => A): Either[ObsError, A] =
    for
      valid            <- config.validate
      transportOptions <- options.validate
      uri              <- websocketUri(config = valid)
      _                <- Either.cond(
             budget > Duration.Zero,
             (),
             ObsError.InvalidConfiguration(message = "Operation budget must be positive"),
           )
      result <- connectValidatedWithin(
                  config        = valid,
                  budget        = budget,
                  uri           = uri,
                  options       = transportOptions,
                  clientOptions = clientOptions,
                )(use = use)
    yield result

  private def connectValidatedWithin[A](
    config:        ObsConfig,
    budget:        FiniteDuration,
    uri:           Uri,
    options:       SttpOptions,
    clientOptions: JdkClientOptions,
  )(use: ObsSession => A): Either[ObsError, A] =
    val deadline = budget.fromNow
    timeoutOption(budget):
      resourceScope:
        for
          beforeConstruction <- remaining(deadline = deadline)
          client             <- ownedClient(
                      clientOptions     = clientOptions,
                      connectionTimeout = config.connectionTimeout.min(beforeConstruction),
                    )
          acquisitionBudget <- remaining(deadline = deadline)
          acquisitionTimeout = config.connectionTimeout.min(acquisitionBudget)
          // readTimeout is ignored by sttp's JDK WebSocket path. Its native builder
          // reads connectTimeout from this non-owning view of the constructed client.
          backend    = HttpClientSyncBackend.usingClient(new AcquisitionHttpClient(client, acquisitionTimeout))
          transport <- open(
                         backend         = backend,
                         uri             = uri,
                         config          = config.copy(connectionTimeout = acquisitionTimeout),
                         abortConnection = () => client.shutdownNow(),
                         options         = options.copy(writeTimeout = options.writeTimeout.min(acquisitionBudget)),
                       )
          sessionBudget <- remaining(deadline = deadline)
          result        <- ObsClient.withTransport(
                      transport = transport,
                      config    = config.copy(
                        handshakeTimeout = config.handshakeTimeout.min(sessionBudget),
                        requestTimeout   = config.requestTimeout.min(sessionBudget),
                      ),
                    )(use = use)
        yield result
    .getOrElse(Left(BudgetExhausted))

  private[sttp] def remaining(deadline: Deadline): Either[ObsError, FiniteDuration] =
    val value = deadline.timeLeft
    if value > Duration.Zero then Right(value)
    else Left(BudgetExhausted)

  /** The caller retains ownership of the injected backend, including on failure. The backend must enforce its own
    * finite connection/upgrade timeout. Acquisition is shielded because JDK sttp may otherwise leave a late upgrade
    * future alive. `abortConnection` must promptly and idempotently force-close this connection, without closing a
    * shared backend, and unblock any pending read/write. It runs on write timeout/interruption and after the bounded
    * Close attempt, including late acquisition and callback failure. Repeated invocations must be harmless.
    */
  def withBackend[A](
    backend:         WebSocketSyncBackend,
    config:          ObsConfig,
    abortConnection: () => Unit,
    options:         SttpOptions = SttpOptions(),
  )(
    use: ObsSession => A
  ): Either[ObsError, A] =
    for
      valid            <- config.validate
      transportOptions <- options.validate
      uri              <- websocketUri(config = valid)
      result           <- connectValidated(
                  backend         = backend,
                  uri             = uri,
                  config          = valid,
                  abortConnection = abortConnection,
                  options         = transportOptions,
                )(
                  use = use
                )
    yield result

  /** Opens and uses one connection from already validated inputs, in a scope of its own that closes the transport
    * before returning. The caller keeps ownership of `backend` and of whatever `abortConnection` closes.
    *
    * Called from the obs-websocket-client-okhttp artifact: treat the signature as binary API and change it only in a
    * minor release together with okhttp.
    */
  private[transport] def connectValidated[A](
    backend:         WebSocketSyncBackend,
    uri:             Uri,
    config:          ObsConfig,
    abortConnection: () => Unit,
    options:         SttpOptions,
  )(
    use: ObsSession => A
  ): Either[ObsError, A] =
    resourceScope:
      open(
        backend         = backend,
        uri             = uri,
        config          = config,
        abortConnection = abortConnection,
        options         = options,
      ).flatMap(transport => ObsClient.withTransport(transport = transport, config = config)(use = use))

  /** Builds the owned JDK client and registers its forced shutdown in the enclosing scope. */
  private def ownedClient(
    clientOptions:     JdkClientOptions,
    connectionTimeout: FiniteDuration,
  )(using ResourceScope): Either[ObsError, HttpClient] =
    clientOptions
      .buildChecked(connectionTimeout = connectionTimeout)
      .map(built => useInScope(built)(_.shutdownNow()))

  /** java.net.URI and sttp tokenize URIs with different grammars, so a validated URI is parsed defensively and any
    * residual failure is reported as configuration rather than as a retryable transport fault.
    *
    * Called from the obs-websocket-client-okhttp artifact: treat the signature as binary API and change it only in a
    * minor release together with okhttp.
    */
  private[transport] def websocketUri(config: ObsConfig): Either[ObsError, Uri] =
    Uri.parse(config.uri).left.map(_ => TransportErrors.InvalidUri)

  private def open(
    backend:         WebSocketSyncBackend,
    uri:             Uri,
    config:          ObsConfig,
    abortConnection: () => Unit,
    options:         SttpOptions,
  )(using ResourceScope): Either[ObsError, SttpTransport] =
    timeoutOption(config.connectionTimeout):
      // JDK sttp does not cancel buildAsync when its waiter is interrupted. Shield
      // acquisition until the backend deadline, and register cleanup before unmasking.
      uninterruptible:
        upgrade(backend = backend, uri = uri, config = config, options = options).map: socket =>
          // Registration happens inside acquisition, before the timeout can discard
          // its result. The outer resource scope outlives both acquisition and use.
          useInScope(
            new SttpTransport(
              socket          = socket,
              maxMessageBytes = config.maxMessageBytes,
              shutdownTimeout = config.shutdownTimeout,
              abortConnection = abortConnection,
              writeTimeout    = options.writeTimeout,
              readIdleTimeout = options.readIdleTimeout,
            )
          )(
            _.close()
          )
    .getOrElse(Left(TransportErrors.ConnectionTimedOut))

  /** Sends the upgrade request. A non-101 response is a rejection; a thrown `SttpClientException` is classified by
    * [[connectionError]].
    */
  private def upgrade(
    backend: WebSocketSyncBackend,
    uri:     Uri,
    config:  ObsConfig,
    options: SttpOptions,
  ): Either[ObsError, SyncWebSocket] =
    basicRequest
      .get(uri)
      .headers(options.headers.entries.map((name, value) => Header(name, value))*)
      .followRedirects(false)
      .readTimeout(config.connectionTimeout)
      .response(asWebSocketUnsafe)
      .send(backend)
      .body
      .catching[SttpClientException] match
      case Left(error)          => Left(connectionError(error = error))
      case Right(Left(_))       => Left(TransportErrors.UpgradeRejected)
      case Right(Right(socket)) => Right(socket)

  private val MaxCauseDepth: Int = 16

  /** Reported when the total connect-and-use budget runs out. */
  private val BudgetExhausted: ObsError = ObsError.Timeout(operation = "operation")

  private def connectionError(error: SttpClientException): ObsError =
    if hasHandshakeCause(failure = error, depth = 0) then TransportErrors.UpgradeRejected
    else TransportErrors.ConnectionFailed

  @tailrec
  private def hasHandshakeCause(failure: Throwable | Null, depth: Int): Boolean = failure match
    case _ if depth >= MaxCauseDepth    => false
    case null                           => false
    case _: WebSocketHandshakeException => true
    case other: Throwable               => hasHandshakeCause(failure = other.getCause, depth = depth + 1)
