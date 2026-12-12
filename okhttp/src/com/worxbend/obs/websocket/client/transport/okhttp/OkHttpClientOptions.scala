package com.worxbend.obs.websocket.client.transport.okhttp

import com.worxbend.obs.websocket.client.ObsError
import java.net.Proxy
import okhttp3.{Interceptor, OkHttpClient}
import scala.concurrent.duration.*
import scala.jdk.DurationConverters.*

/** Options for the private OkHttp client owned by `connect`; backend injection remains available through
  * `SttpObsClient.withBackend`. The connection deadline always comes from `ObsConfig.connectionTimeout`, matching the
  * JDK backend entrypoint. The optional deadlines map onto the OkHttp client's own budgets and complement — never
  * replace — the session-level deadlines in `SttpOptions` and `ObsConfig`. Every deadline, including
  * `ObsConfig.connectionTimeout`, is clamped to OkHttp's representable range of 1 ms to `Int.MaxValue` ms rather than
  * rejected.
  *
  * A caller-built OkHttp client passed through `SttpObsClient.withBackend` gets none of this hardening automatically;
  * pass its `OkHttpClient.Builder` through `OkHttpClientOptions.harden` (or `configure` to also apply these proxy and
  * deadline settings) before calling `.build()`. Otherwise redirects are followed and `maxMessageBytes` measures
  * inflated bytes, because OkHttp skips network interceptors on WebSocket calls and `Sec-WebSocket-Extensions` must be
  * stripped from the request and the response by an application interceptor.
  *
  * @param proxy
  *   Proxy passed to `OkHttpClient.Builder.proxy`; `None` keeps OkHttp's default proxy selection.
  * @param readTimeout
  *   OkHttp client read budget. The upgrade request carries `ObsConfig.connectionTimeout` as its per-request read
  *   timeout, and sttp's OkHttp backend applies that over the client value, so this field does not affect the
  *   WebSocket connection made by the `OkHttpObsClient` and `OkHttpReconnectingObsClient` entrypoints.
  * @param writeTimeout
  *   Budget passed to `OkHttpClient.Builder.writeTimeout`. Must be positive.
  * @param callTimeout
  *   Budget passed to `OkHttpClient.Builder.callTimeout`. Must be positive.
  */
final case class OkHttpClientOptions(
  proxy:        Option[Proxy] = None,
  readTimeout:  Option[FiniteDuration] = None,
  writeTimeout: Option[FiniteDuration] = None,
  callTimeout:  Option[FiniteDuration] = None,
):
  /** Returns `Right(this)`, or `InvalidConfiguration` when any configured deadline is not positive. */
  def validate: Either[ObsError, OkHttpClientOptions] =
    if Seq(readTimeout, writeTimeout, callTimeout).exists(_.exists(_ <= Duration.Zero)) then
      Left(ObsError.InvalidConfiguration(message = "OkHttp client deadlines must be positive"))
    else Right(this)

  /** Applies `OkHttpClientOptions.harden` along with `connectionTimeout`, `proxy`, and configured deadlines onto
    * `builder`, returning `builder` so custom TLS or socket options can be chained before `build()`.
    */
  def configure(builder: OkHttpClient.Builder, connectionTimeout: FiniteDuration): OkHttpClient.Builder =
    import OkHttpClientOptions.{harden, javaDeadline}
    val hardened = harden(builder = builder).connectTimeout(javaDeadline(duration = connectionTimeout))
    proxy.foreach(value => hardened.proxy(value))
    readTimeout.foreach(value => hardened.readTimeout(javaDeadline(duration = value)))
    writeTimeout.foreach(value => hardened.writeTimeout(javaDeadline(duration = value)))
    callTimeout.foreach(value => hardened.callTimeout(javaDeadline(duration = value)))
    hardened

  private[okhttp] def build(connectionTimeout: FiniteDuration): OkHttpClient =
    configure(builder = new OkHttpClient.Builder(), connectionTimeout = connectionTimeout).build()

  override def toString: String =
    s"OkHttpClientOptions(proxy=<redacted>, readTimeout=$readTimeout, writeTimeout=$writeTimeout, callTimeout=$callTimeout)"

object OkHttpClientOptions:
  /** Disables redirect following and strips `Sec-WebSocket-Extensions` on `builder` so a custom `OkHttpClient` passed
    * through `SttpObsClient.withBackend` keeps the same redirect and `maxMessageBytes` guarantees as `OkHttpObsClient`.
    */
  def harden(builder: OkHttpClient.Builder): OkHttpClient.Builder =
    val hardened = builder
      .followRedirects(false)
      .followSslRedirects(false)
    if !hardened.interceptors().contains(RefuseExtensions) then hardened.addInterceptor(RefuseExtensions)
    else hardened

  /** Clamps a positive deadline into the range OkHttp can represent. OkHttp truncates every timeout to whole
    * milliseconds, where 0 means "no timeout", so a sub-millisecond deadline would silently become infinite; it also
    * rejects values above `Int.MaxValue` milliseconds (about 24.8 days) with `IllegalArgumentException`.
    */
  private[okhttp] def okHttpDeadline(duration: FiniteDuration): FiniteDuration =
    duration.max(MinDeadline).min(MaxDeadline)

  /** [[okHttpDeadline]] as the `java.time.Duration` the OkHttp builder takes. */
  private def javaDeadline(duration: FiniteDuration): java.time.Duration = okHttpDeadline(duration = duration).toJava

  /** Strips `Sec-WebSocket-Extensions` from the upgrade request and its response. OkHttp otherwise offers
    * permessage-deflate and inflates each message without bound before `maxMessageBytes` can see it; refusing every
    * extension keeps that cap tracking wire bytes. It is an application interceptor because OkHttp skips network
    * interceptors on WebSocket calls.
    */
  private val RefuseExtensions: Interceptor = chain =>
    val request = chain.request().newBuilder().removeHeader(ExtensionsHeader).build()
    chain.proceed(request).newBuilder().removeHeader(ExtensionsHeader).build()

  private val ExtensionsHeader: String    = "Sec-WebSocket-Extensions"
  private val MinDeadline: FiniteDuration = 1.millis
  private val MaxDeadline: FiniteDuration = Int.MaxValue.toLong.millis
