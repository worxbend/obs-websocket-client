package com.worxbend.obs.websocket.client.transport.okhttp

import com.worxbend.obs.websocket.client.protocol.Protocol
import com.worxbend.obs.websocket.client.reconnect.{ReconnectDecision, ReconnectPolicy}
import com.worxbend.obs.websocket.client.transport.sttp.LocalWebSocketPeer
import com.worxbend.obs.websocket.client.{ObsConfig, ObsError}
import munit.FunSuite
import scala.concurrent.duration.*

/** okhttp-specific client cases; the cross-backend wire contract lives in [[OkHttpContractSuite]]. */
class OkHttpObsClientSuite extends FunSuite:
  test("read idle deadline aborts a stalled connection and still releases TCP"):
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket = socket)
      LocalWebSocketPeer.send(socket = socket, text = """{"op":0,"d":{"obsWebSocketVersion":"5.7.0","rpcVersion":1}}""")
      assertEquals(Protocol.decode(text = LocalWebSocketPeer.receive(socket = socket)._2).toOption.get.op, 1)
      LocalWebSocketPeer.send(socket = socket, text = """{"op":2,"d":{"negotiatedRpcVersion":1}}""")
      assertEquals(Protocol.decode(text = LocalWebSocketPeer.receive(socket = socket)._2).toOption.get.op, 6)
      assertEquals(socket.getInputStream.read(), -1, "A force-aborted connection must still release TCP")
    val options = OkHttpOptions(readIdleTimeout = Some(100.millis))
    val result  = LocalWebSocketPeer.run(server = serve): uri =>
      OkHttpObsClient.connect(config = ObsConfig(uri = uri), options = options)(use =
        _.rawRequest(requestType = "GetVersion")
      )
    assertEquals(result, Left(ObsError.Timeout(operation = "read")))

  test("reconnect entrypoint validates transport options before connecting"):
    val policy = ReconnectPolicy.create(maxRetries = 0).toOption.get
    assertEquals(
      OkHttpReconnectingObsClient.run(
        config  = ObsConfig(),
        policy  = policy,
        options = OkHttpOptions(writeTimeout = Duration.Zero),
      )((_, _) => ReconnectDecision.Complete(value = ())),
      Left(ObsError.InvalidConfiguration(message = "Write deadline must be positive")),
    )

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
    val policy = ReconnectPolicy.create(maxRetries = 0).toOption.get
    assertEquals(
      OkHttpReconnectingObsClient.run(config = ObsConfig(), policy = policy, clientOptions = invalidClientOptions)(
        (_, _) => fail(message = "must not connect")
      ),
      invalidClientDeadline,
    )
