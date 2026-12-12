package com.worxbend.obs.websocket.client.transport.okhttp

import com.worxbend.obs.websocket.client.transport.sttp.SttpObsClient
import com.worxbend.obs.websocket.client.{ObsConfig, ObsError, ObsSession}
import java.util.concurrent.locks.LockSupport
import okhttp3.OkHttpClient
import ox.{resourceScope, useInScope}
import scala.concurrent.duration.*
import sttp.client4.okhttp.OkHttpSyncBackend

/** OkHttp entrypoints own each connection for precisely the callback's lifetime, mirroring `SttpObsClient`. Callers
  * with their own client or backend belong at `SttpObsClient.withBackend` directly, so this module deliberately adds
  * no injected-backend variant. A caller-built OkHttp client loses this module's hardening unless its
  * `OkHttpClient.Builder` is passed through `OkHttpClientOptions.harden` (or `configure`) before `.build()`, which
  * disables `followRedirects` and `followSslRedirects` and strips `Sec-WebSocket-Extensions` from the request and the
  * response with an application interceptor (OkHttp skips network interceptors on WebSocket calls). Otherwise redirects
  * are followed and `maxMessageBytes` measures inflated bytes.
  *
  * One observable difference from the JDK backend: an HTTP upgrade rejection surfaces as "WebSocket connection failed"
  * rather than "WebSocket upgrade rejected", because OkHttp reports it as a generic `ProtocolException` instead of the
  * JDK's dedicated handshake exception.
  *
  * Size enforcement differs likewise: OkHttp aggregates continuation frames internally before delivery, and
  * `OkHttpClient.Builder` (verified against OkHttp 5.5.0) exposes no message or frame size cap, so `maxMessageBytes`
  * is checked on the already-materialized message and a breach aborts the connection — fail-fast, but after one
  * oversized allocation. The private client refuses permessage-deflate, so that allocation tracks wire bytes rather
  * than an unbounded inflation, and it never follows an upgrade redirect.
  */
object OkHttpObsClient:
  /** Create and close a private OkHttp client together with the OBS connection. Validates `config`, then `options`,
    * then `clientOptions`, then parses the URI, before allocating anything; each failure is `InvalidConfiguration`.
    * Blocks until `use` returns, then returns its result, or the `ObsError` that ended the connection.
    */
  def connect[A](
    config:        ObsConfig,
    options:       OkHttpOptions = OkHttpOptions(),
    clientOptions: OkHttpClientOptions = OkHttpClientOptions(),
  )(use: ObsSession => A): Either[ObsError, A] =
    for
      valid              <- config.validate
      validOptions       <- options.validate
      validClientOptions <- clientOptions.validate
      uri                <- SttpObsClient.websocketUri(config = valid)
      result             <- resourceScope:
                  // The upgrade request reuses connectionTimeout as its OkHttp read timeout, so clamp it once for both.
                  val connectionTimeout = OkHttpClientOptions.okHttpDeadline(duration = valid.connectionTimeout)
                  val client = useInScope(validClientOptions.build(connectionTimeout = connectionTimeout))(release)
                  SttpObsClient.connectValidated(
                    backend         = OkHttpSyncBackend.usingClient(client = client),
                    uri             = uri,
                    config          = valid.copy(connectionTimeout = connectionTimeout),
                    abortConnection = () => abort(client = client),
                    options         = validOptions,
                  )(
                    use = use
                  )
    yield result

  /** OkHttp's `close()` only queues the graceful Close frame on a writer thread, so an immediate force-close would
    * race the frame off the wire. Abortion therefore waits up to `AbortGrace` while the WebSocket reader still holds
    * its dispatcher slot (OkHttp runs the reader loop on the call thread), then cancels every in-flight call on the
    * owned dispatcher, which promptly and idempotently force-closes this connection and unblocks pending reads and
    * writes. Non-graceful aborts therefore also wait up to `AbortGrace` unless the reader exits first. The dispatcher
    * itself stays usable, so repeated invocation is harmless. Scope exit shuts down the dispatcher's executor and
    * evicts the connection pool (see `release`). The caller's interrupt flag is cleared for the bounded wait, so
    * `parkNanos` really parks, and restored afterwards; the wait never swallows an interrupt.
    */
  private[okhttp] def abort(client: OkHttpClient): Unit =
    val deadline    = AbortGrace.fromNow
    val interrupted = Thread.interrupted()
    try
      while client.dispatcher.runningCallsCount() > 0 && deadline.hasTimeLeft() do
        LockSupport.parkNanos(AbortPoll.toNanos)
    finally if interrupted then Thread.currentThread().interrupt()
    client.dispatcher.cancelAll()

  private def release(client: OkHttpClient): Unit =
    client.dispatcher.executorService.shutdown()
    client.connectionPool.evictAll()

  private val AbortGrace: FiniteDuration = 100.millis
  private val AbortPoll: FiniteDuration  = 2.millis
