package com.worxbend.obs.websocket.client.transport.pekko

import com.worxbend.obs.websocket.client.transport.TransportErrors
import com.worxbend.obs.websocket.client.{ObsClient, ObsConfig, ObsError, ObsSession}
import org.apache.pekko.actor.ActorSystem

import ox.either.catching
import ox.{resourceScope, timeoutOption, uninterruptible, useInScope, ResourceScope}
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*
import sttp.capabilities.pekko.PekkoStreams

import sttp.client4.ws.async.asWebSocketUnsafe
import sttp.client4.{basicRequest, SttpClientException, WebSocketStreamBackend}
import sttp.model.{Header, Uri}
import sttp.ws.WebSocket

/** Pekko entrypoints own each connection for precisely the callback's lifetime, mirroring `SttpObsClient`. The
  * blocking direct-style session API is presented unchanged; the `ActorSystem` stays an internal implementation
  * detail. Callers needing a custom actor system supply their own backend through [[withBackend]]; the library never
  * terminates a caller-owned system. Unlike the JDK-backed adapters (sttp, zio, fs2), there is no `JdkClientOptions`
  * parameter: the backend is Pekko-native, so proxy/TLS/pool tuning belongs to the caller-supplied backend through
  * [[withBackend]] or to Pekko configuration.
  *
  * sttp's Pekko backend reports a failed upgrade handshake as a delivered response, so an HTTP upgrade rejection
  * always surfaces as "WebSocket upgrade rejected" through the response-body path. A backend failure that sttp
  * classifies as an `SttpClientException` means the connection itself failed and maps to "WebSocket connection
  * failed"; any other exception is a defect and propagates unchanged, as DESIGN.md requires.
  *
  * An acquisition that outlasts `ObsConfig.connectionTimeout` surfaces as `Timeout("connection")`, and an invalid
  * config, invalid options or an unparseable URI surfaces as `InvalidConfiguration` before any socket opens (and, for
  * [[connect]], before any actor system is created).
  */
object PekkoObsClient:
  /** Create and terminate a private actor system and Pekko backend together with the OBS connection. Abortion fails
    * this connection's byte transport, promptly unblocking reads/writes without relying on connection pools or a
    * peer Close reply. The finite acquisition deadline does not become live TCP idle policy. Scope exit waits
    * for `whenTerminated` with a bounded wait before returning; after expiry termination continues in the
    * background. Errors follow the object contract above.
    */
  def connect[A](
    config:  ObsConfig,
    options: PekkoOptions = PekkoOptions(),
  )(use: ObsSession => A): Either[ObsError, A] =
    for
      valid        <- config.validate
      validOptions <- options.validate
      _            <- websocketUri(config = valid)
      result       <- resourceScope:
                  val system = useInScope(ActorSystem(name = newSystemName()))(shutdownSystem(_))
                  withNativeSystem(system = system, config = valid, options = validOptions)(use = use)
    yield result

  /** Native factory seam also works with a caller-owned system: only the per-connection transport is aborted. */
  private[pekko] def withNativeSystem[A](system: ActorSystem, config: ObsConfig, options: PekkoOptions)(
    use: ObsSession => A
  ): Either[ObsError, A] =
    resourceScope:
      for
        valid            <- config.validate
        transportOptions <- options.validate
        uri              <- websocketUri(config = valid)
        connection        = useInScope(PekkoConnectionFactory.create(
                       system            = system,
                       connectionTimeout = valid.connectionTimeout,
                     ))(_.abort())
        result <- runSession(
                    backend         = connection.backend,
                    uri             = uri,
                    config          = valid,
                    abortConnection = connection.abort,
                    options         = transportOptions,
                    ownership       = AcquisitionOwnership.NativeConnection,
                    awaitClosed     = connection.awaitClosed,
                  )(
                    use = use
                  )
      yield result

  /** The caller retains ownership of the injected backend and its actor system, including on failure; the library
    * never terminates them. Requests use an infinite read timeout so acquisition does not impose live TCP idle policy.
    * The backend must independently enforce a finite connection AND upgrade deadline: sttp's Pekko backend alone
    * cannot enforce a finite upgrade deadline without imposing idle policy. Use a custom native client/factory to
    * supply that guarantee. This entrypoint shields acquisition until that backend deadline, so cancellation may
    * exceed `connectionTimeout`; late sockets are registered before cancellation is unmasked.
    * `abortConnection` must promptly and idempotently
    * force-close this connection, without closing a shared backend, and unblock any pending read/write. It runs on
    * write timeout/interruption and after the bounded Close attempt, including late acquisition and callback failure.
    * Repeated invocations must be harmless. Library does not wait for native stream termination on a caller backend:
    * `abortConnection` runs right after the Close frame is enqueued, so it must not discard queued outbound frames
    * (or must delay until the stream completes). Errors follow the object contract above.
    */
  def withBackend[A](
    backend:         WebSocketStreamBackend[Future, PekkoStreams],
    config:          ObsConfig,
    abortConnection: () => Unit,
    options:         PekkoOptions = PekkoOptions(),
  )(
    use: ObsSession => A
  ): Either[ObsError, A] =
    resourceScope:
      for
        valid            <- config.validate
        transportOptions <- options.validate
        uri              <- websocketUri(config = valid)
        result           <- runSession(
                    backend         = backend,
                    uri             = uri,
                    config          = valid,
                    abortConnection = abortConnection,
                    options         = transportOptions,
                    ownership       = AcquisitionOwnership.CallerBackend,
                    // A caller backend exposes no native termination hook, so Close cannot await stream completion.
                    awaitClosed = () => (),
                  )(
                    use = use
                  )
      yield result

  /** Shared tail of both entrypoints once config, options and URI are valid: acquire the transport in the caller's
    * resource scope and run the session over it.
    */
  private def runSession[A](
    backend:         WebSocketStreamBackend[Future, PekkoStreams],
    uri:             Uri,
    config:          ObsConfig,
    abortConnection: () => Unit,
    options:         PekkoOptions,
    ownership:       AcquisitionOwnership,
    awaitClosed:     () => Unit,
  )(
    use: ObsSession => A
  )(using ResourceScope): Either[ObsError, A] =
    open(
      backend         = backend,
      uri             = uri,
      config          = config,
      abortConnection = abortConnection,
      options         = options,
      ownership       = ownership,
      awaitClosed     = awaitClosed,
    ).flatMap: transport =>
      ObsClient.withTransport(transport = transport, config = config)(use = use)

  /** java.net.URI and sttp tokenize URIs with different grammars, so a validated URI is parsed defensively and any
    * residual failure is reported as configuration rather than as a retryable transport fault.
    */
  private[pekko] def websocketUri(config: ObsConfig): Either[ObsError, Uri] =
    Uri.parse(config.uri).left.map(_ => TransportErrors.InvalidUri)

  private def open(
    backend:         WebSocketStreamBackend[Future, PekkoStreams],
    uri:             Uri,
    config:          ObsConfig,
    abortConnection: () => Unit,
    options:         PekkoOptions,
    ownership:       AcquisitionOwnership,
    awaitClosed:     () => Unit,
  )(using ResourceScope): Either[ObsError, PekkoTransport] =
    timeoutOption(config.connectionTimeout):
      def acquire(): Either[ObsError, PekkoTransport] =
        upgrade(backend = backend, uri = uri, options = options).map: socket =>
          register(
            socket          = socket,
            config          = config,
            abortConnection = abortConnection,
            options         = options,
            awaitClosed     = awaitClosed,
          )
      ownership match
        case AcquisitionOwnership.CallerBackend    => uninterruptible(acquire())
        case AcquisitionOwnership.NativeConnection =>
          try acquire()
          catch
            case interrupted: InterruptedException =>
              // Destroy before timeoutOption joins its worker. The switch also kills any late materialization.
              abortConnection()
              throw interrupted
    .getOrElse(Left(TransportErrors.ConnectionTimedOut))

  private def upgrade(
    backend: WebSocketStreamBackend[Future, PekkoStreams],
    uri:     Uri,
    options: PekkoOptions,
  ): Either[ObsError, WebSocket[Future]] =
    val response = PekkoRunner
      .await(future =
        basicRequest
          .get(uri)
          .headers(options.headers.entries.map((name, value) => Header(name, value))*)
          .followRedirects(false)
          .readTimeout(Duration.Inf)
          .response(asWebSocketUnsafe)
          .send(backend)
          .map(_.body)(using ExecutionContext.parasitic)
      )
      .catching[SttpClientException]
    response match
      case Left(_)              => Left(TransportErrors.ConnectionFailed)
      case Right(Left(_))       => Left(TransportErrors.UpgradeRejected)
      case Right(Right(socket)) => Right(socket)

  /** Registration happens inside acquisition, before the timeout can discard its result. The outer resource scope
    * outlives both acquisition and use.
    */
  private def register(
    socket:          WebSocket[Future],
    config:          ObsConfig,
    abortConnection: () => Unit,
    options:         PekkoOptions,
    awaitClosed:     () => Unit,
  )(using ResourceScope): PekkoTransport =
    useInScope(
      new PekkoTransport(
        socket          = socket,
        maxMessageBytes = config.maxMessageBytes,
        shutdownTimeout = config.shutdownTimeout,
        abortConnection = abortConnection,
        writeTimeout    = options.writeTimeout,
        readIdleTimeout = options.readIdleTimeout,
        awaitClosed     = awaitClosed,
      )
    )(
      _.close()
    )

  private enum AcquisitionOwnership:
    case NativeConnection, CallerBackend

  /** Termination normally completes in milliseconds; the bounded await exists so a wedged actor system cannot pin the
    * closing scope forever. After expiry the scope proceeds and termination continues in the background.
    */
  private[pekko] def shutdownSystem(
    system:  ActorSystem,
    timeout: FiniteDuration = PekkoObsClient.TerminationTimeout,
  ): Unit =
    val _ = system.terminate()
    val _ = timeoutOption(timeout)(PekkoRunner.await(future = system.whenTerminated))

  /** Name prefix of every actor system this client owns; tests match live threads against it. */
  private[pekko] val SystemNamePrefix: String = "obs-websocket-client-pekko-"

  private[pekko] def newSystemName(): String =
    s"$SystemNamePrefix${SystemIds.incrementAndGet()}"

  private val SystemIds = new java.util.concurrent.atomic.AtomicLong(0)

  /** Bounds the termination wait at scope exit; see [[shutdownSystem]]. */
  private val TerminationTimeout: FiniteDuration = 5.seconds
