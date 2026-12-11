package com.worxbend.obs.websocket.client.transport.zio

import com.worxbend.obs.websocket.client.transport.{JdkClientOptions, ShieldedAcquisition, TransportErrors}
import com.worxbend.obs.websocket.client.{ObsClient, ObsConfig, ObsError, ObsSession}
import _root_.zio.Task
import ox.either.catching
import ox.{resourceScope, useInScope, ResourceScope}
import sttp.capabilities.zio.ZioStreams
import sttp.client4.httpclient.zio.HttpClientZioBackend
import sttp.client4.ws.async.asWebSocketUnsafe
import sttp.client4.{basicRequest, SttpClientException, WebSocketStreamBackend}
import sttp.model.{Header, Uri}
import sttp.ws.WebSocket

/** ZIO entrypoints own each connection for precisely the callback's lifetime, mirroring `SttpObsClient`. The blocking
  * direct-style session API is presented unchanged; the ZIO runtime stays an internal implementation detail. Callers
  * needing a fully custom client supply their own backend through [[withBackend]]; proxy and TLS knobs for the owned
  * JDK client live in [[com.worxbend.obs.websocket.client.transport.JdkClientOptions]].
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
object ZioObsClient:
  /** Create and close a private JDK client and ZIO backend together with the OBS connection. Errors follow the object
    * contract above.
    */
  def connect[A](
    config:        ObsConfig,
    options:       ZioOptions = ZioOptions(),
    clientOptions: JdkClientOptions = JdkClientOptions(),
  )(use: ObsSession => A): Either[ObsError, A] =
    for
      valid        <- config.validate
      validOptions <- options.validate
      uri          <- websocketUri(config = valid)
      result       <- resourceScope:
                  clientOptions.buildChecked(connectionTimeout = valid.connectionTimeout).flatMap: built =>
                    val client = useInScope(built)(_.shutdownNow())
                    connectValidated(
                      backend         = HttpClientZioBackend.usingClient(client = client),
                      config          = valid,
                      uri             = uri,
                      abortConnection = () => client.shutdownNow(),
                      options         = validOptions,
                    )(
                      use = use
                    )
    yield result

  /** The caller retains ownership of the injected backend, including on failure. Acquisition runs shielded until the
    * backend finishes, because some backends (such as the JDK HttpClient) keep a late upgrade alive after the waiter
    * is interrupted. Neither the deadline nor caller interruption cuts it short, so the backend must enforce its own
    * finite connection/upgrade timeout. `abortConnection` must promptly and idempotently force-close this connection,
    * without closing a shared backend, and unblock any pending read/write. It runs on write timeout/interruption and
    * after the bounded Close attempt, including late acquisition and callback failure. Repeated invocations must be
    * harmless. Errors follow the object contract above.
    */
  def withBackend[A](
    backend:         WebSocketStreamBackend[Task, ZioStreams],
    config:          ObsConfig,
    abortConnection: () => Unit,
    options:         ZioOptions = ZioOptions(),
  )(
    use: ObsSession => A
  ): Either[ObsError, A] =
    for
      valid        <- config.validate
      validOptions <- options.validate
      uri          <- websocketUri(config = valid)
      result       <- connectValidated(
                  backend         = backend,
                  config          = valid,
                  uri             = uri,
                  abortConnection = abortConnection,
                  options         = validOptions,
                )(
                  use = use
                )
    yield result

  /** Shared tail of both entrypoints once config, options and URI are valid: acquire the transport and run the session
    * inside one resource scope.
    */
  private def connectValidated[A](
    backend:         WebSocketStreamBackend[Task, ZioStreams],
    config:          ObsConfig,
    uri:             Uri,
    abortConnection: () => Unit,
    options:         ZioOptions,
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
  private[zio] def websocketUri(config: ObsConfig): Either[ObsError, Uri] =
    Uri.parse(config.uri).left.map(_ => TransportErrors.InvalidUri)

  private def open(
    backend:         WebSocketStreamBackend[Task, ZioStreams],
    uri:             Uri,
    config:          ObsConfig,
    abortConnection: () => Unit,
    options:         ZioOptions,
  )(using ResourceScope): Either[ObsError, ZioTransport] =
    // The JDK client underneath the ZIO backend does not cancel buildAsync when its waiter is interrupted. Shield
    // acquisition until the backend deadline, and register cleanup before unmasking.
    ShieldedAcquisition.within(timeout = config.connectionTimeout):
      upgrade(backend = backend, uri = uri, config = config, options = options).map: socket =>
        // Registration happens inside acquisition, before the timeout can discard
        // its result. The outer resource scope outlives both acquisition and use.
        useInScope(
          new ZioTransport(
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
    backend: WebSocketStreamBackend[Task, ZioStreams],
    uri:     Uri,
    config:  ObsConfig,
    options: ZioOptions,
  ): Either[ObsError, WebSocket[Task]] =
    val attempt = ZioRunner
      .await(effect =
        basicRequest
          .get(uri)
          .headers(options.headers.entries.map((name, value) => Header(name, value))*)
          .followRedirects(false)
          // sttp's HttpClient WebSocket path ignores this read timeout. On the owned-client path the JDK HttpClient
          // connectTimeout, set from config.connectionTimeout by JdkClientOptions.build, bounds the upgrade; injected
          // backends must bound acquisition themselves (see withBackend).
          .readTimeout(config.connectionTimeout)
          .response(asWebSocketUnsafe)
          .send(backend)
          .map(_.body)
      )
      .catching[SttpClientException]
    attempt match
      case Left(_)              => Left(TransportErrors.ConnectionFailed)
      case Right(Left(_))       => Left(TransportErrors.UpgradeRejected)
      case Right(Right(socket)) => Right(socket)
