package com.worxbend.obs.websocket.client.transport.zio

import com.worxbend.obs.websocket.client.reconnect.{ReconnectDecision, ReconnectPolicy}
import com.worxbend.obs.websocket.client.{ObsConfig, ObsError}
import _root_.zio.{Task, ZIO}
import munit.FunSuite
import scala.concurrent.duration.*
import sttp.capabilities.zio.ZioStreams
import sttp.client4.httpclient.zio.HttpClientZioBackend
import sttp.client4.testing.ResponseStub
import sttp.client4.{GenericRequest, SttpClientException, WebSocketStreamBackend}

/** ZIO-specific client cases; the cross-backend wire contract lives in [[ZioContractSuite]]. */
class ZioObsClientSuite extends FunSuite:
  test("injected backend entrypoint rejects malformed URI as configuration"):
    val result = ZioObsClient.withBackend(
      backend = HttpClientZioBackend.stub,
      config  = ObsConfig(uri = "ws://localhost:invalid"),
      () => fail("No connection acquired"),
    )(_ => ())
    assertEquals(
      result,
      Left(
        ObsError.InvalidConfiguration(message = "Expected ws/wss URI with host, without credentials, query or fragment")
      ),
    )

  test("injected backend entrypoint validates transport options"):
    assertEquals(
      ZioObsClient.withBackend(
        backend = HttpClientZioBackend.stub,
        config  = ObsConfig(),
        () => fail("No connection acquired"),
        options = ZioOptions(writeTimeout = Duration.Zero),
      )(_ => ()),
      Left(ObsError.InvalidConfiguration(message = "Write deadline must be positive")),
    )

  test("residual sttp URI parse failures are configuration errors"):
    assertEquals(
      ZioObsClient.websocketUri(config = ObsConfig(uri = "ws://localhost:invalid")),
      Left(ObsError.InvalidConfiguration(message = "Invalid WebSocket URI")),
    )
    assert(ZioObsClient.websocketUri(config = ObsConfig()).isRight)

  test("client options apply proxy and TLS configuration to the owned JDK client"):
    val unreachable = java.net.ProxySelector.of(new java.net.InetSocketAddress("127.0.0.1", 1))
    val selected    = new java.util.concurrent.atomic.AtomicBoolean(false)
    val proxy       = new java.net.ProxySelector:
      def select(uri: java.net.URI): java.util.List[java.net.Proxy] =
        selected.set(true)
        unreachable.select(uri)
      def connectFailed(uri: java.net.URI, address: java.net.SocketAddress, error: java.io.IOException): Unit =
        unreachable.connectFailed(uri, address, error)
    val clientOptions = com.worxbend.obs.websocket.client.transport.JdkClientOptions(
      proxy      = Some(proxy),
      sslContext = Some(javax.net.ssl.SSLContext.getDefault),
    )
    val result =
      ZioObsClient.connect(config = ObsConfig(uri = "ws://127.0.0.1:1"), clientOptions = clientOptions)(_ => ())
    assert(selected.get(), "The owned JDK client must consult the configured proxy selector")
    assertEquals(result, Left(ObsError.Transport(message = "WebSocket connection failed")))

  test("reconnect entrypoint validates transport options before connecting"):
    val policy = ReconnectPolicy.create(maxRetries = 0).toOption.get
    assertEquals(
      ZioReconnectingObsClient.run(
        config  = ObsConfig(),
        policy  = policy,
        options = ZioOptions(writeTimeout = Duration.Zero),
      )((_, _) => ReconnectDecision.Complete(value = ())),
      Left(ObsError.InvalidConfiguration(message = "Write deadline must be positive")),
    )

  test("connection deadline keeps a finished upgrade rejection"):
    val backend = HttpClientZioBackend.stub.whenAnyRequest
      .thenRespondF: (_: GenericRequest[?, ?]) =>
        ZIO.succeed(ResponseStub.exact(Left("late rejection"))).delay(_root_.zio.Duration.fromMillis(400))
    assertEquals(
      connect(backend = backend, connectionTimeout = 50.millis),
      Left(ObsError.Transport(message = "WebSocket upgrade rejected")),
    )

  test("connection deadline keeps a finished connection failure"):
    val backend = HttpClientZioBackend.stub.whenAnyRequest
      .thenRespondF: (request: GenericRequest[?, ?]) =>
        ZIO
          .fail(new SttpClientException.ConnectException(request, new java.net.ConnectException("secret")))
          .delay(_root_.zio.Duration.fromMillis(400))
    assertEquals(
      connect(backend = backend, connectionTimeout = 50.millis),
      Left(ObsError.Transport(message = "WebSocket connection failed")),
    )

  test("connection deadline stays a timeout when acquisition publishes no outcome"):
    val backend = HttpClientZioBackend.stub.whenAnyRequest
      .thenRespondF: (_: GenericRequest[?, ?]) =>
        ZIO.fail(new IllegalStateException("not a client failure")).delay(_root_.zio.Duration.fromMillis(400))
    assertEquals(
      connect(backend = backend, connectionTimeout = 50.millis),
      Left(ObsError.Timeout(operation = "connection")),
    )

  private def connect(
    backend:           WebSocketStreamBackend[Task, ZioStreams],
    connectionTimeout: FiniteDuration,
  ): Either[ObsError, Unit] =
    ZioObsClient.withBackend(
      backend = backend,
      config  = ObsConfig(connectionTimeout = connectionTimeout),
      () => fail("No connection acquired"),
    )(_ => ())
