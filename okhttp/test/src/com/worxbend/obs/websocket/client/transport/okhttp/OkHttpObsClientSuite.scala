package com.worxbend.obs.websocket.client.transport.okhttp

import com.worxbend.obs.websocket.client.protocol.Protocol
import com.worxbend.obs.websocket.client.reconnect.ReconnectPolicy
import com.worxbend.obs.websocket.client.transport.sttp.{rightValue, LocalWebSocketPeer}
import com.worxbend.obs.websocket.client.{ObsConfig, ObsError}
import java.net.{InetAddress, ServerSocket, SocketTimeoutException}
import java.nio.charset.StandardCharsets.UTF_8
import munit.FunSuite
import scala.concurrent.duration.*

/** okhttp-specific client cases; the cross-backend wire contract lives in [[OkHttpContractSuite]]. */
class OkHttpObsClientSuite extends FunSuite:
  test("read idle deadline aborts a stalled connection and still releases TCP"):
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket = socket)
      LocalWebSocketPeer.send(socket = socket, text = """{"op":0,"d":{"obsWebSocketVersion":"5.7.0","rpcVersion":1}}""")
      assertEquals(Protocol.decode(text = LocalWebSocketPeer.receive(socket = socket)._2).rightValue.op, 1)
      LocalWebSocketPeer.send(socket = socket, text = """{"op":2,"d":{"negotiatedRpcVersion":1}}""")
      assertEquals(Protocol.decode(text = LocalWebSocketPeer.receive(socket = socket)._2).rightValue.op, 6)
      assertEquals(socket.getInputStream.read(), -1, "A force-aborted connection must still release TCP")
    val options = OkHttpOptions(readIdleTimeout = Some(100.millis))
    val result  = LocalWebSocketPeer.run(server = serve): uri =>
      OkHttpObsClient.connect(config = ObsConfig(uri = uri), options = options)(use =
        _.rawRequest(requestType = "GetVersion")
      )
    assertEquals(result, Left(ObsError.Timeout(operation = "read")))

  test("upgrade redirects are refused rather than followed"):
    val target = new ServerSocket(0, 1, InetAddress.getLoopbackAddress)
    try
      def redirect(socket: java.net.Socket): Unit =
        val _        = LocalWebSocketPeer.readHeaders(socket = socket)
        val location = s"http://localhost:${target.getLocalPort}/"
        val response = s"HTTP/1.1 302 Found\r\nLocation: $location\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        socket.getOutputStream.write(response.getBytes(UTF_8))
        socket.getOutputStream.flush()
      val result = LocalWebSocketPeer.run(server = redirect): uri =>
        OkHttpObsClient.connect(config = ObsConfig(uri = uri))(_ => ())
      assertEquals(result, Left(ObsError.Transport(message = "WebSocket connection failed")))
      target.setSoTimeout(200)
      val _ = intercept[SocketTimeoutException](body = target.accept())
    finally target.close()

  test("upgrade offers no extensions, so permessage-deflate cannot bypass the size cap"):
    def serve(socket: java.net.Socket): Unit =
      val request = LocalWebSocketPeer.readHeaders(socket = socket)
      assert(!request.toLowerCase.contains("sec-websocket-extensions"), "No extension may be offered")
      LocalWebSocketPeer.acceptUpgrade(socket = socket, request = request)
      LocalWebSocketPeer.send(socket = socket, text = """{"op":0,"d":{"obsWebSocketVersion":"5.7.0","rpcVersion":1}}""")
      assertEquals(Protocol.decode(text = LocalWebSocketPeer.receive(socket = socket)._2).rightValue.op, 1)
      LocalWebSocketPeer.send(socket            = socket, text = """{"op":2,"d":{"negotiatedRpcVersion":1}}""")
      LocalWebSocketPeer.answerDiscovery(socket = socket)
      assertEquals(LocalWebSocketPeer.receive(socket = socket)._1, 8)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      OkHttpObsClient.connect(config = ObsConfig(uri = uri))(_ => ())
    assertEquals(result, Right(()))

  private val invalidClientOptions  = OkHttpClientOptions(readTimeout = Some(Duration.Zero))
  private val invalidClientDeadline =
    Left(ObsError.InvalidConfiguration(message = "OkHttp client deadlines must be positive"))

  test("connect validates client options before connecting"):
    assertEquals(
      OkHttpObsClient.connect(config = ObsConfig(), clientOptions = invalidClientOptions)(use =
        _ => fail(message = "must not connect")
      ),
      invalidClientDeadline,
    )

  test("reconnect entrypoint returns the client options validation error"):
    val policy = ReconnectPolicy.create(maxRetries = 0).rightValue
    assertEquals(
      OkHttpReconnectingObsClient.run(config = ObsConfig(), policy = policy, clientOptions = invalidClientOptions)(
        (_, _) => fail(message = "must not connect")
      ),
      invalidClientDeadline,
    )
