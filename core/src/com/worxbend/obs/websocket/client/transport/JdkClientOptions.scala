package com.worxbend.obs.websocket.client.transport

import com.worxbend.obs.websocket.client.ObsError
import java.net.ProxySelector
import java.net.http.HttpClient
import javax.net.ssl.SSLContext
import scala.concurrent.duration.FiniteDuration
import scala.jdk.DurationConverters.*
import ox.either.catching

/** Options for the private JDK client owned by `connect` on the JDK-backed adapters (sttp, zio, fs2); backend
  * injection remains available for other backends. TLS hostname verification stays enabled. Custom trust/key material
  * belongs in the supplied SSL context. Rendering redacts the proxy and SSL context identities, which may carry
  * environment-specific or sensitive details.
  */
final case class JdkClientOptions(
  proxy:      Option[ProxySelector] = None,
  sslContext: Option[SSLContext] = None,
):
  private[client] def build(connectionTimeout: FiniteDuration): HttpClient =
    val builder = HttpClient.newBuilder().connectTimeout(connectionTimeout.toJava)
    proxy.foreach(value => builder.proxy(value))
    sslContext.foreach(value => builder.sslContext(value))
    builder.build()

  /** [[build]] for `Either`-returning connects: the JDK throws `IllegalStateException` for an SSL context that was
    * never initialized. The exception text is dropped because it may describe the environment.
    */
  private[client] def buildChecked(connectionTimeout: FiniteDuration): Either[ObsError, HttpClient] =
    build(connectionTimeout = connectionTimeout)
      .catching[IllegalStateException]
      .left
      .map(_ => ObsError.InvalidConfiguration(message = "SSL context is not initialized"))

  override def toString: String = "JdkClientOptions(proxy=<redacted>, sslContext=<redacted>)"
