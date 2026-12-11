package com.worxbend.obs.websocket.client.transport.okhttp

import com.worxbend.obs.websocket.client.ObsError
import java.net.Proxy
import okhttp3.OkHttpClient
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
    val builder = new OkHttpClient.Builder().connectTimeout(connectionTimeout.toJava)
    proxy.foreach(value => builder.proxy(value))
    readTimeout.foreach(value => builder.readTimeout(value.toJava))
    writeTimeout.foreach(value => builder.writeTimeout(value.toJava))
    callTimeout.foreach(value => builder.callTimeout(value.toJava))
    builder.build()

  override def toString: String =
    s"OkHttpClientOptions(proxy=<redacted>, readTimeout=$readTimeout, writeTimeout=$writeTimeout, callTimeout=$callTimeout)"
