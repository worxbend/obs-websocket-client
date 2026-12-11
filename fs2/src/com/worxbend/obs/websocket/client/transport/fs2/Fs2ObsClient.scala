package com.worxbend.obs.websocket.client.transport.fs2

import cats.effect.IO
import com.worxbend.obs.websocket.client.transport.{JdkClientOptions, ShieldedAcquisition, TransportErrors}
import com.worxbend.obs.websocket.client.{ObsClient, ObsConfig, ObsError, ObsSession}
import ox.either.catching
import ox.{resourceScope, useInScope, ResourceScope}
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.httpclient.fs2.HttpClientFs2Backend
import sttp.client4.ws.async.asWebSocketUnsafe
import sttp.client4.{basicRequest, SttpClientException, WebSocketStreamBackend}
import sttp.model.{Header, Uri}
import sttp.ws.WebSocket

/** fs2 entrypoints own each connection for precisely the callback's lifetime, mirroring `SttpObsClient`. The blocking
  * direct-style session API is presented unchanged; the cats-effect runtime and the dispatcher stay internal
  * implementation details. Callers needing a fully custom client supply their own backend through [[withBackend]];
  * proxy and TLS knobs for the owned JDK client live in [[com.worxbend.obs.websocket.client.transport.JdkClientOptions]].
  *
  * sttp's async HTTP-client backend recovers a failed upgrade handshake into a delivered response, so an HTTP upgrade
  * rejection always surfaces as "WebSocket upgrade rejected" through the response-body path. A thrown
  * `SttpClientException` means the connection itself failed and maps to "WebSocket connection failed". Any other
  * exception thrown by the backend is a defect: it propagates raw when raised within `connectionTimeout` and is
  * reported as `Timeout("connection")` when raised after it.
  *
  * Acquisition runs shielded until it finishes. A result it produces after `ObsConfig.connectionTimeout` (an upgrade
  * rejection or a connection failure, including the owned JDK client's own handshake timeout) is kept.
  * `Timeout("connection")` is returned only when the deadline passes and acquisition publishes no outcome. [[connect]]
  * bounds wall-clock time through the owned client's connect timeout; [[withBackend]] relies on the backend's own
  * deadline. An invalid config, invalid options, an uninitialized SSL context or an unparseable URI surfaces as
  * `InvalidConfiguration` before any socket opens.
  */
object Fs2ObsClient:
  /** Create and close a private JDK client, dispatcher, and fs2 backend together with the OBS connection. Errors follow
    * the object contract above. Any `InterruptedException` escaping connect, including one from `use`, is rethrown
    * with the interrupt flag set rather than mapped to an `ObsError`.
    */
  def connect[A](
    config:        ObsConfig,
    options:       Fs2Options = Fs2Options(),
    clientOptions: JdkClientOptions = JdkClientOptions(),
  )(use: ObsSession => A): Either[ObsError, A] =
    for
      (valid, validOptions, uri) <- validated(config = config, options = options)
      result                     <-
        try
          resourceScope:
            clientOptions.buildChecked(connectionTimeout = valid.connectionTimeout).flatMap: built =>
              val client          = useInScope(built)(_.shutdownNow())
              val ownedDispatcher = Fs2Dispatcher.allocate()
              connectValidated(
                backend         = HttpClientFs2Backend.usingClient[IO](client = client, dispatcher = ownedDispatcher),
                config          = valid,
                uri             = uri,
                abortConnection = () => client.shutdownNow(),
                options         = validOptions,
              )(
                use = use
              )
        catch
          case interrupted: InterruptedException =>
            // Scope finalizers join uninterruptibly and clear the flag set at the allocation boundary.
            Thread.currentThread().interrupt()
            throw interrupted
    yield result

  /** The caller retains ownership of the injected backend, including on failure. The backend must enforce its own
    * finite connection/upgrade timeout. Acquisition is shielded because the underlying JDK client may otherwise leave
    * a late upgrade future alive. `abortConnection` must promptly and idempotently force-close this connection,
    * without closing a shared backend, and unblock any pending read/write. It runs on write timeout/interruption and
    * after the bounded Close attempt, including late acquisition and callback failure. Repeated invocations must be
    * harmless. Errors follow the object contract above. `InterruptedException` propagates unchanged; the interrupt
    * flag is not restored.
    */
  def withBackend[A](
    backend:         WebSocketStreamBackend[IO, Fs2Streams[IO]],
    config:          ObsConfig,
    abortConnection: () => Unit,
    options:         Fs2Options = Fs2Options(),
  )(
    use: ObsSession => A
  ): Either[ObsError, A] =
    for
      (valid, validOptions, uri) <- validated(config = config, options = options)
      result                     <- connectValidated(
                  backend         = backend,
                  config          = valid,
                  uri             = uri,
                  abortConnection = abortConnection,
                  options         = validOptions,
                )(
                  use = use
                )
    yield result

  /** Shared head of both entrypoints: validates config, then options, then parses the URI, stopping at the first error.
    */
  private def validated(config: ObsConfig, options: Fs2Options): Either[ObsError, (ObsConfig, Fs2Options, Uri)] =
    for
      valid        <- config.validate
      validOptions <- options.validate
      uri          <- websocketUri(config = valid)
    yield (valid, validOptions, uri)

  /** Shared tail of both entrypoints once config, options and URI are valid: acquire the transport and run the session
    * inside one resource scope.
    */
  private def connectValidated[A](
    backend:         WebSocketStreamBackend[IO, Fs2Streams[IO]],
    config:          ObsConfig,
    uri:             Uri,
    abortConnection: () => Unit,
    options:         Fs2Options,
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
      ).flatMap: transport =>
        ObsClient.withTransport(transport = transport, config = config)(use = use)

  /** java.net.URI and sttp tokenize URIs with different grammars, so a validated URI is parsed defensively and any
    * residual failure is reported as configuration rather than as a retryable transport fault.
    */
  private[fs2] def websocketUri(config: ObsConfig): Either[ObsError, Uri] =
    Uri.parse(config.uri).left.map(_ => TransportErrors.InvalidUri)

  private def open(
    backend:         WebSocketStreamBackend[IO, Fs2Streams[IO]],
    uri:             Uri,
    config:          ObsConfig,
    abortConnection: () => Unit,
    options:         Fs2Options,
  )(using ResourceScope): Either[ObsError, Fs2Transport] =
    // The JDK client under the fs2 backend does not cancel buildAsync when its waiter is interrupted. Shield
    // acquisition until it finishes and register cleanup inside it, so a result published after connectionTimeout is
    // still released by the outer scope.
    ShieldedAcquisition.within(timeout = config.connectionTimeout):
      upgrade(backend = backend, uri = uri, config = config, options = options).map: socket =>
        // The outer resource scope outlives both acquisition and use.
        useInScope(
          new Fs2Transport(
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

  private def upgrade(
    backend: WebSocketStreamBackend[IO, Fs2Streams[IO]],
    uri:     Uri,
    config:  ObsConfig,
    options: Fs2Options,
  ): Either[ObsError, WebSocket[IO]] =
    val response = Fs2Runner
      .await(effect =
        basicRequest
          .get(uri)
          .headers(options.headers.entries.map((name, value) => Header(name, value))*)
          .followRedirects(false)
          .readTimeout(config.connectionTimeout)
          .response(asWebSocketUnsafe)
          .send(backend)
          .map(_.body)
      )
      .catching[SttpClientException]
    response match
      case Left(_)              => Left(TransportErrors.ConnectionFailed)
      case Right(Left(_))       => Left(TransportErrors.UpgradeRejected)
      case Right(Right(socket)) => Right(socket)
