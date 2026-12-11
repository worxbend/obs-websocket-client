package com.worxbend.obs.websocket.client.transport.fs2

import cats.effect.IO
import cats.effect.std.Dispatcher
import com.worxbend.obs.websocket.client.transport.JdkClientOptions
import com.worxbend.obs.websocket.client.transport.sttp.LocalWebSocketPeer
import com.worxbend.obs.websocket.client.transport.sttp.LocalWebSocketPeer.ObsOp
import com.worxbend.obs.websocket.client.{ObsConfig, ObsError}
import Fs2Runner.given
import java.io.IOException
import java.net.{
  InetAddress,
  InetSocketAddress,
  Proxy,
  ProxySelector,
  ServerSocket,
  Socket,
  SocketAddress,
  SocketTimeoutException,
  URI,
}
import java.nio.charset.StandardCharsets.UTF_8
import java.net.http.HttpClient
import java.util.concurrent.atomic.AtomicInteger
import javax.net.ssl.SSLContext
import munit.FunSuite
import scala.concurrent.duration.*
import sttp.client4.httpclient.fs2.HttpClientFs2Backend
import sttp.client4.testing.ResponseStub
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.{GenericRequest, SttpClientException, WebSocketStreamBackend}

/** fs2-specific client cases; the cross-backend wire contract lives in [[Fs2ContractSuite]]. */
class Fs2ObsClientSuite extends FunSuite:
  test("injected backend entrypoint rejects malformed URI as configuration"):
    val result = Fs2ObsClient.withBackend(
      backend         = HttpClientFs2Backend.stub[IO],
      config          = ObsConfig(uri = "ws://localhost:invalid"),
      abortConnection = () => fail("No connection acquired"),
    )(_ => ())
    assertEquals(
      result,
      Left(
        ObsError.InvalidConfiguration(message = "Expected ws/wss URI with host, without credentials, query or fragment")
      ),
    )

  test("injected backend entrypoint validates transport options"):
    assertEquals(
      Fs2ObsClient.withBackend(
        backend         = HttpClientFs2Backend.stub[IO],
        config          = ObsConfig(),
        abortConnection = () => fail("No connection acquired"),
        options         = Fs2Options(writeTimeout = Duration.Zero),
      )(_ => ()),
      Left(ObsError.InvalidConfiguration(message = "Write deadline must be positive")),
    )

  test("residual sttp URI parse failures are configuration errors"):
    assertEquals(
      Fs2ObsClient.websocketUri(config = ObsConfig(uri = "ws://localhost:invalid")),
      Left(ObsError.InvalidConfiguration(message = "Invalid WebSocket URI")),
    )
    assert(Fs2ObsClient.websocketUri(config = ObsConfig()).isRight)

  test("client options apply proxy and TLS configuration to the owned JDK client"):
    val selections = new AtomicInteger()
    val proxy      = new ProxySelector:
      def select(uri: URI): java.util.List[Proxy] =
        val _ = selections.incrementAndGet()
        java.util.List.of(new Proxy(Proxy.Type.HTTP, new InetSocketAddress("127.0.0.1", 1)))
      def connectFailed(uri: URI, address: SocketAddress, error: IOException): Unit = ()
    val clientOptions = JdkClientOptions(proxy = Some(proxy), sslContext = Some(SSLContext.getDefault))
    val result        =
      Fs2ObsClient.connect(config = ObsConfig(uri = "ws://127.0.0.1:1"), clientOptions = clientOptions)(_ => ())
    assertEquals(result, Left(ObsError.Transport(message = "WebSocket connection failed")))
    assert(selections.get() > 0, "The owned JDK client must consult the configured proxy selector")

  test("an uninitialized SSL context is a configuration error, not a thrown exception"):
    val clientOptions = JdkClientOptions(sslContext = Some(SSLContext.getInstance("TLS")))
    assertEquals(
      Fs2ObsClient.connect(config = ObsConfig(uri = "ws://127.0.0.1:1"), clientOptions = clientOptions)(_ => ()),
      Left(ObsError.InvalidConfiguration(message = "SSL context is not initialized")),
    )

  test("caller-owned backend and dispatcher remain usable after a rejected connection"):
    ox.resourceScope:
      val client          = ox.useInScope(HttpClient.newHttpClient())(_.shutdownNow())
      val (dispatcher, _) = ox.useInScope(Dispatcher.parallel[IO].allocated.unsafeRunSync())((_, release) =>
        release.unsafeRunSync()
      )
      val backend                      = HttpClientFs2Backend.usingClient[IO](client = client, dispatcher = dispatcher)
      def reject(socket: Socket): Unit =
        val _ = LocalWebSocketPeer.rejectUpgrade(socket = socket, status = "403 Forbidden")
      for _ <- 1 to 2 do
        val result = LocalWebSocketPeer.run(server = reject): uri =>
          Fs2ObsClient.withBackend(
            backend         = backend,
            config          = ObsConfig(uri = uri),
            abortConnection = () => fail("No connection acquired"),
          )(_ => ())
        assertEquals(result, Left(ObsError.Transport(message = "WebSocket upgrade rejected")))

  test("upgrade redirects are refused rather than followed"):
    val target = new ServerSocket(0, 1, InetAddress.getLoopbackAddress)
    try
      def redirect(socket: Socket): Unit =
        val _        = LocalWebSocketPeer.readHeaders(socket = socket)
        val location = s"http://localhost:${target.getLocalPort}/"
        val response = s"HTTP/1.1 302 Found\r\nLocation: $location\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        socket.getOutputStream.write(response.getBytes(UTF_8))
        socket.getOutputStream.flush()
      val result = LocalWebSocketPeer.run(server = redirect): uri =>
        Fs2ObsClient.connect(config = ObsConfig(uri = uri))(_ => ())
      assertEquals(result, Left(ObsError.Transport(message = "WebSocket upgrade rejected")))
      target.setSoTimeout(200)
      val _ = intercept[SocketTimeoutException](body = target.accept())
    finally target.close()

  test("upgrade offers no extensions"):
    def serve(socket: Socket): Unit =
      val request = LocalWebSocketPeer.readHeaders(socket = socket)
      assert(!request.toLowerCase.contains("sec-websocket-extensions"), "No extension may be offered")
      LocalWebSocketPeer.acceptUpgrade(socket = socket, request = request)
      LocalWebSocketPeer.send(socket          = socket, text    = LocalWebSocketPeer.Hello)
      assertEquals(LocalWebSocketPeer.receiveMessage(socket = socket).op, ObsOp.Identify)
      LocalWebSocketPeer.send(socket            = socket, text = LocalWebSocketPeer.Identified)
      LocalWebSocketPeer.answerDiscovery(socket = socket)
      LocalWebSocketPeer.expectClose(socket     = socket)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      Fs2ObsClient.connect(config = ObsConfig(uri = uri))(_ => ())
    assertEquals(result, Right(()))

  test("connection deadline keeps a finished upgrade rejection"):
    val backend = HttpClientFs2Backend
      .stub[IO]
      .whenAnyRequest
      .thenRespondF: (_: GenericRequest[?, ?]) =>
        IO.sleep(400.millis).flatMap(_ => IO.pure(ResponseStub.exact(Left("late rejection"))))
    assertEquals(
      connect(backend = backend, connectionTimeout = 50.millis),
      Left(ObsError.Transport(message = "WebSocket upgrade rejected")),
    )

  test("connection deadline keeps a finished connection failure"):
    val backend = HttpClientFs2Backend
      .stub[IO]
      .whenAnyRequest
      .thenRespondF: (request: GenericRequest[?, ?]) =>
        IO.sleep(400.millis).flatMap: _ =>
          IO.raiseError(
            new SttpClientException.ConnectException(request, new java.net.ConnectException("secret"))
          )
    assertEquals(
      connect(backend = backend, connectionTimeout = 50.millis),
      Left(ObsError.Transport(message = "WebSocket connection failed")),
    )

  test("interrupted dispatcher startup propagates InterruptedException and keeps the interrupt flag"):
    val _ = Thread.interrupted()
    Thread.currentThread().interrupt()
    val thrown =
      try
        val _ = Fs2ObsClient.connect(config = ObsConfig(uri = "ws://127.0.0.1:1"))(_ => ())
        None
      catch case error: InterruptedException => Some(error)
    try
      assert(thrown.isDefined)
      assert(Thread.currentThread().isInterrupted)
    finally
      val _ = Thread.interrupted()

  test("connection deadline stays a timeout when acquisition publishes no outcome"):
    val backend = HttpClientFs2Backend
      .stub[IO]
      .whenAnyRequest
      .thenRespondF: (_: GenericRequest[?, ?]) =>
        IO.sleep(400.millis).flatMap(_ => IO.raiseError(new IllegalStateException("not a client failure")))
    assertEquals(
      connect(backend = backend, connectionTimeout = 50.millis),
      Left(ObsError.Timeout(operation = "connection")),
    )

  test("a non-client backend exception raised before the deadline propagates raw"):
    val defect  = new IllegalStateException("not a client failure")
    val backend = HttpClientFs2Backend
      .stub[IO]
      .whenAnyRequest
      .thenRespondF((_: GenericRequest[?, ?]) => IO.raiseError(defect))
    val thrown = intercept[IllegalStateException]:
      connect(backend = backend, connectionTimeout = 5.seconds)
    assert(thrown eq defect)

  private def connect(
    backend:           WebSocketStreamBackend[IO, Fs2Streams[IO]],
    connectionTimeout: FiniteDuration,
  ): Either[ObsError, Unit] =
    Fs2ObsClient.withBackend(
      backend         = backend,
      config          = ObsConfig(connectionTimeout = connectionTimeout),
      abortConnection = () => fail("No connection acquired"),
    )(_ => ())
