package com.worxbend.obs.websocket.client.transport.okhttp

import com.worxbend.obs.websocket.client.ObsError
import java.net.{InetSocketAddress, Proxy}
import munit.FunSuite
import okhttp3.OkHttpClient
import scala.concurrent.duration.*

class OkHttpClientOptionsSuite extends FunSuite:
  test("defaults validate and render innocuous deadlines with the proxy redacted"):
    val options = OkHttpClientOptions()
    assertEquals(options.validate, Right(options))
    assertEquals(
      options.toString,
      "OkHttpClientOptions(proxy=<redacted>, readTimeout=None, writeTimeout=None, callTimeout=None)",
    )
    val configured = OkHttpClientOptions(
      proxy        = Some(new Proxy(Proxy.Type.HTTP, new InetSocketAddress("127.0.0.1", 3128))),
      readTimeout  = Some(2.seconds),
      writeTimeout = Some(3.seconds),
      callTimeout  = Some(4.seconds),
    )
    assertEquals(
      configured.toString,
      "OkHttpClientOptions(proxy=<redacted>, readTimeout=Some(2 seconds), writeTimeout=Some(3 seconds), callTimeout=Some(4 seconds))",
    )

  test("nonpositive deadlines are rejected"):
    val error = Left(ObsError.InvalidConfiguration(message = "OkHttp client deadlines must be positive"))
    assertEquals(OkHttpClientOptions(readTimeout = Some(Duration.Zero)).validate, error)
    assertEquals(OkHttpClientOptions(writeTimeout = Some((-1).second)).validate, error)
    assertEquals(OkHttpClientOptions(callTimeout = Some(Duration.Zero)).validate, error)

  test("build applies the connection deadline and leaves unset knobs to OkHttp"):
    val client = OkHttpClientOptions().build(connectionTimeout = 5.millis)
    assertEquals(client.connectTimeoutMillis, 5)
    assertEquals(client.proxy, null)
    assert(!client.followRedirects, "Upgrade redirects must not be followed")
    assert(!client.followSslRedirects, "Upgrade redirects must not downgrade or cross schemes")

  test("build applies proxy and every explicit deadline"):
    val proxy   = new Proxy(Proxy.Type.HTTP, new InetSocketAddress("127.0.0.1", 8080))
    val options = OkHttpClientOptions(
      proxy        = Some(proxy),
      readTimeout  = Some(2.seconds),
      writeTimeout = Some(3.seconds),
      callTimeout  = Some(4.seconds),
    )
    assertEquals(options.validate, Right(options))
    val client = options.build(connectionTimeout = 7.millis)
    assertEquals(client.connectTimeoutMillis, 7)
    assertEquals(client.readTimeoutMillis, 2000)
    assertEquals(client.writeTimeoutMillis, 3000)
    assertEquals(client.callTimeoutMillis, 4000)
    assertEquals(client.proxy, proxy)

  test("build clamps deadlines into OkHttp's millisecond range instead of disabling or rejecting them"):
    val client = OkHttpClientOptions(readTimeout = Some(30.days), callTimeout = Some(500.micros))
      .build(connectionTimeout = 500.micros)
    assertEquals(client.connectTimeoutMillis, 1)
    assertEquals(client.callTimeoutMillis, 1)
    assertEquals(client.readTimeoutMillis, Int.MaxValue)

  test("harden disables redirects, adds extension refusal once, and preserves caller settings"):
    val builder = new OkHttpClient.Builder()
      .followRedirects(true)
      .followSslRedirects(true)
      .retryOnConnectionFailure(false)
    val once   = OkHttpClientOptions.harden(builder = builder)
    val twice  = OkHttpClientOptions.harden(builder = once)
    val client = twice.build()
    assertEquals(once, builder)
    assertEquals(twice, builder)
    assert(!client.followRedirects, "Upgrade redirects must not be followed")
    assert(!client.followSslRedirects, "Upgrade redirects must not downgrade or cross schemes")
    assert(!client.retryOnConnectionFailure, "Caller builder settings must stay intact")
    assertEquals(client.interceptors.size, 1)

  test("configure hardens a caller builder and applies options while preserving untouched knobs"):
    val callerProxy = new Proxy(Proxy.Type.HTTP, new InetSocketAddress("127.0.0.1", 9000))
    val builder     = new OkHttpClient.Builder()
      .followRedirects(true)
      .followSslRedirects(true)
      .retryOnConnectionFailure(false)
      .proxy(callerProxy)
    val configured = OkHttpClientOptions(writeTimeout = Some(3.seconds))
      .configure(builder = builder, connectionTimeout = 500.micros)
    val client = configured.build()
    assertEquals(configured, builder)
    assert(!client.followRedirects, "Upgrade redirects must not be followed")
    assert(!client.followSslRedirects, "Upgrade redirects must not downgrade or cross schemes")
    assert(!client.retryOnConnectionFailure, "Caller builder settings must stay intact")
    assertEquals(client.proxy, callerProxy)
    assertEquals(client.connectTimeoutMillis, 1)
    assertEquals(client.writeTimeoutMillis, 3000)
    assertEquals(client.interceptors.size, 1)
