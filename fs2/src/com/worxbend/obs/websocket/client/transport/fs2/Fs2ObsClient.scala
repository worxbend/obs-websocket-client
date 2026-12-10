package com.worxbend.obs.websocket.client.transport.fs2

import cats.effect.IO
import cats.effect.std.Dispatcher
import com.worxbend.obs.websocket.client.transport.JdkClientOptions
import com.worxbend.obs.websocket.client.{ObsClient, ObsConfig, ObsError, ObsSession}
import Fs2Runner.given
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.atomic.AtomicReference
import ox.either.catching
import ox.{resourceScope, timeoutOption, uninterruptible, useInScope, ResourceScope}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Success, Try}
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.httpclient.fs2.HttpClientFs2Backend
import sttp.client4.ws.async.asWebSocketUnsafe
import sttp.client4.{basicRequest, SttpClientException, WebSocketStreamBackend}
import sttp.model.{Header, Uri}

/** fs2 entrypoints own each connection for precisely the callback's lifetime, mirroring `SttpObsClient`. The blocking
  * direct-style session API is presented unchanged; the cats-effect runtime and the dispatcher stay internal
  * implementation details. Callers needing a fully custom client supply their own backend through [[withBackend]];
  * proxy and TLS knobs for the owned JDK client live in [[com.worxbend.obs.websocket.client.transport.JdkClientOptions]].
  *
  * sttp's async HTTP-client backend recovers a failed upgrade handshake into a delivered response, so an HTTP upgrade
  * rejection always surfaces as "WebSocket upgrade rejected" through the response-body path; a thrown backend exception
  * means the connection itself failed and maps to "WebSocket connection failed".
  */
object Fs2ObsClient:
  /** Create and close a private JDK client, dispatcher, and fs2 backend together with the OBS connection. */
  def connect[A](
    config:        ObsConfig,
    options:       Fs2Options = Fs2Options(),
    clientOptions: JdkClientOptions = JdkClientOptions(),
  )(use: ObsSession => A): Either[ObsError, A] =
    config.validate.flatMap: valid =>
      options.validate.flatMap: validOptions =>
        try
          resourceScope:
            val client = useInScope(clientOptions.build(connectionTimeout = valid.connectionTimeout))(_.shutdownNow())
            val ownedDispatcher = allocateDispatcher()
            withBackend(
              backend = HttpClientFs2Backend.usingClient[IO](client = client, dispatcher = ownedDispatcher),
              config  = valid,
              () => client.shutdownNow(),
              options = validOptions,
            )(
              use = use
            )
        catch
          case interrupted: InterruptedException =>
            // Scope finalizers join uninterruptibly and clear the flag set at the allocation boundary.
            Thread.currentThread().interrupt()
            throw interrupted

  /** The caller retains ownership of the injected backend, including on failure. The backend must enforce its own
    * finite connection/upgrade timeout. Acquisition is shielded because the underlying JDK client may otherwise leave
    * a late upgrade future alive. `abortConnection` must promptly and idempotently force-close this connection,
    * without closing a shared backend, and unblock any pending read/write. It runs on write timeout/interruption and
    * after the bounded Close attempt, including late acquisition and callback failure. Repeated invocations must be
    * harmless.
    */
  def withBackend[A](
    backend:         WebSocketStreamBackend[IO, Fs2Streams[IO]],
    config:          ObsConfig,
    abortConnection: () => Unit,
    options:         Fs2Options = Fs2Options(),
  )(
    use: ObsSession => A
  ): Either[ObsError, A] =
    resourceScope:
      for
        valid            <- config.validate
        transportOptions <- options.validate
        uri              <- websocketUri(config = valid)
        transport        <- open(
                       backend         = backend,
                       uri             = uri,
                       config          = valid,
                       abortConnection = abortConnection,
                       options         = transportOptions,
                     )
        result <- ObsClient.withTransport(transport = transport, config = valid)(use = use)
      yield result

  /** java.net.URI and sttp tokenize URIs with different grammars, so a validated URI is parsed defensively and any
    * residual failure is reported as configuration rather than as a retryable transport fault.
    */
  private[fs2] def websocketUri(config: ObsConfig): Either[ObsError, Uri] =
    Uri.parse(config.uri).left.map(_ => ObsError.InvalidConfiguration(message = "Invalid WebSocket URI"))

  private def open(
    backend:         WebSocketStreamBackend[IO, Fs2Streams[IO]],
    uri:             Uri,
    config:          ObsConfig,
    abortConnection: () => Unit,
    options:         Fs2Options,
  )(using ResourceScope): Either[ObsError, Fs2Transport] =
    // Ox 1.0.9 uninterruptible drops a returned Either when its joiner was interrupted, and timeoutOption then
    // substitutes a connection timeout. Publish the finished outcome so that race cannot discard it.
    val shieldedOutcome = new AtomicReference(Option.empty[Either[ObsError, Fs2Transport]])
    val withinDeadline  = timeoutOption(config.connectionTimeout):
      // The JDK client underneath the fs2 backend does not cancel buildAsync when its waiter is interrupted. Shield
      // acquisition until the backend deadline, and register cleanup before unmasking.
      uninterruptible:
        val acquired =
          Fs2Runner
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
            .left
            .map(_ => ObsError.Transport(message = "WebSocket upgrade rejected"))
            .catching[SttpClientException]
            .left
            .map(_ => ObsError.Transport(message = "WebSocket connection failed"))
            .flatten
            .map: socket =>
              // Registration happens inside acquisition, before the timeout can discard
              // its result. The outer resource scope outlives both acquisition and use.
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
        shieldedOutcome.set(Some(acquired))
        acquired
    withinDeadline.orElse(shieldedOutcome.get()).getOrElse(Left(ObsError.Timeout(operation = "connection")))

  /** `unsafeRunSync` is `unsafeRunTimed(...).get`. On `InterruptedException` that path cancels without waiting, returns
    * `None`, and the `.get` becomes `NoSuchElementException` with the interrupt flag cleared. A tuple already queued
    * is not dequeued, and cancelling the completed fiber does not run `Resource.allocated`'s release.
    */
  private[fs2] def allocateDispatcher()(using ResourceScope): Dispatcher[IO] =
    val (future, cancel) = Dispatcher.parallel[IO].allocated.unsafeToFutureCancelable()
    val completion       = new LinkedBlockingQueue[Try[(Dispatcher[IO], IO[Unit])]]()
    future.onComplete(outcome => completion.put(outcome))(using ExecutionContext.parasitic)
    val taken =
      try completion.take()
      catch
        case interrupted: InterruptedException =>
          try releaseInterruptedAllocation(queued = Option(completion.poll()), cancel = cancel)
          finally Thread.currentThread().interrupt()
          throw interrupted
    val (dispatcher, releaseDispatcher) = taken.get
    // Register only a release that was actually taken, before backend construction can fail.
    useInScope(dispatcher)(_ => releaseDispatcher.unsafeRunSync())

  /** Cancel does not release a tuple that was already published. Run a taken release; otherwise wait until
    * cancellation finalizers finish, then release a tuple that won that race.
    */
  private[fs2] def releaseInterruptedAllocation(
    queued: => Option[Try[(Dispatcher[IO], IO[Unit])]],
    cancel: () => Future[Unit],
  ): Unit =
    val cancellation = cancel()
    queued match
      case Some(Success((_, release))) =>
        awaitEffect(release)
        awaitFuture(cancellation)
      case _ =>
        awaitFuture(cancellation)
        queued match
          case Some(Success((_, release))) => awaitEffect(release)
          case _                           => ()

  private def awaitEffect(effect: IO[Unit]): Unit =
    val (future, _) = effect.unsafeToFutureCancelable()
    awaitFuture(future)

  private def awaitFuture(future: Future[Unit]): Unit =
    uninterruptible:
      val completion = new LinkedBlockingQueue[Try[Unit]]()
      future.onComplete(outcome => completion.put(outcome))(using ExecutionContext.parasitic)
      val _ = completion.take().get
