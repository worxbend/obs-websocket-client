package com.worxbend.obs.websocket.client.transport.okhttp

import com.worxbend.obs.websocket.client.ObsError
import java.net.Proxy
import okhttp3.{Interceptor, OkHttpClient}
import scala.concurrent.duration.*
import scala.jdk.DurationConverters.*

/** Options for the private OkHttp client owned by `connect`; backend injection remains available through
  * `SttpObsClient.withBackend`. The connection deadline always comes from `ObsConfig.connectionTimeout`, matching the
  * JDK backend entrypoint. The optional deadlines map onto the OkHttp client's own budgets and complement — never
  * replace — the session-level deadlines in `SttpOptions` and `ObsConfig`.
  *
  * @param readTimeout
  *   OkHttp client read budget. The upgrade request carries `ObsConfig.connectionTimeout` as its per-request read
  *   timeout, and sttp's OkHttp backend applies that over the client value, so this field does not affect the
  *   WebSocket connection made by the `OkHttpObsClient` and `OkHttpReconnectingObsClient` entrypoints.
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

  private[okhttp] def build(connectionTimeout: FiniteDuration): OkHttpClient =
    import OkHttpClientOptions.okHttpDeadline
    val builder = new OkHttpClient.Builder()
      .connectTimeout(okHttpDeadline(duration = connectionTimeout).toJava)
      .followRedirects(false)
      .followSslRedirects(false)
      .addInterceptor(OkHttpClientOptions.RefuseExtensions)
    proxy.foreach(value => builder.proxy(value))
    readTimeout.foreach(value => builder.readTimeout(okHttpDeadline(duration = value).toJava))
    writeTimeout.foreach(value => builder.writeTimeout(okHttpDeadline(duration = value).toJava))
    callTimeout.foreach(value => builder.callTimeout(okHttpDeadline(duration = value).toJava))
    builder.build()

  override def toString: String =
    s"OkHttpClientOptions(proxy=<redacted>, readTimeout=$readTimeout, writeTimeout=$writeTimeout, callTimeout=$callTimeout)"

object OkHttpClientOptions:
  /** Clamps a positive deadline into the range OkHttp can represent. OkHttp truncates every timeout to whole
    * milliseconds, where 0 means "no timeout", so a sub-millisecond deadline would silently become infinite; it also
    * rejects values above `Int.MaxValue` milliseconds (about 24.8 days) with `IllegalArgumentException`.
    */
  private[okhttp] def okHttpDeadline(duration: FiniteDuration): FiniteDuration =
    duration.max(MinDeadline).min(MaxDeadline)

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
