package com.worxbend.obs.websocket.client.transport.zio

import com.worxbend.obs.websocket.client.reconnect.{
  ReconnectDecision,
  ReconnectNotice,
  ReconnectPolicy,
  ReconnectTiming,
}
import com.worxbend.obs.websocket.client.transport.{HandshakeHeaders, JdkClientOptions}
import com.worxbend.obs.websocket.client.transport.sttp.LocalWebSocketPeer
import com.worxbend.obs.websocket.client.{EventSubscriptions, ObsConfig, ObsError, ObsSession}
import java.io.IOException
import java.net.{Proxy, ProxySelector, SocketAddress, URI}
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import javax.net.ssl.SSLContext
import munit.FunSuite
import ox.{resourceScope, useInScope}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import sttp.client4.GenericRequest
import sttp.client4.httpclient.zio.HttpClientZioBackend

class ZioReconnectingObsClientSuite extends FunSuite:
  private val policy =
    ReconnectPolicy.create(maxRetries = 3, initialDelay = 1.millis, jitterFraction = 0.0).toOption.get
  private val immediate = ReconnectTiming(nextJitter = () => 0.5, sleep = _ => ())

  test("owned-client settings and backend options are forwarded to every attempt and fresh generation"):
    val proxy = new ProxySelector:
      def select(uri:        URI): java.util.List[Proxy]                            = java.util.List.of(Proxy.NO_PROXY)
      def connectFailed(uri: URI, address: SocketAddress, error: IOException): Unit = ()
    val tls           = SSLContext.getDefault
    val clientOptions = JdkClientOptions(proxy = Some(proxy), sslContext = Some(tls))
    val options       = ZioOptions(
      writeTimeout = 2.seconds,
      headers      = HandshakeHeaders.create(entries = Vector("X-Reconnect" -> "retained")).toOption.get,
    )
    val transient       = ObsError.Transport(message = "opening failed")
    var calls           = Vector.empty[(ObsConfig, ZioOptions, JdkClientOptions)]
    val clientConnector = new ZioReconnectingObsClient.ClientConnector:
      def connect[A](config: ObsConfig, options: ZioOptions, clientOptions: JdkClientOptions)(
        use: ObsSession => A
      ): Either[ObsError, A] =
        calls = calls :+ ((config, options, clientOptions))
        if calls.size == 1 then Left(transient)
        else ZioObsClient.connect(config = config, options = options, clientOptions = clientOptions)(use = use)

    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.identify(socket        = socket)
      LocalWebSocketPeer.answerDiscovery(socket = socket)
      LocalWebSocketPeer.expectClose(socket     = socket)

    val desired = EventSubscriptions.fromLong(value = 65536).toOption.get
    val result  = LocalWebSocketPeer.runAll(scripts = List(serve, serve)): uri =>
      ZioReconnectingObsClient.runWith(
        config          = ObsConfig(uri = uri),
        policy          = policy,
        timing          = immediate,
        onNotice        = _ => (),
        options         = options,
        clientOptions   = clientOptions,
        clientConnector = clientConnector,
      ): (generation, _) =>
        if generation.value == 2 then ReconnectDecision.Retry(cause = transient, desiredSubscriptions = desired)
        else ReconnectDecision.Complete(value                       = generation.value)
    assertEquals(result, Right(3L))
    assertEquals(calls.size, 3)
    calls.foreach: (_, forwardedOptions, forwardedClientOptions) =>
      assert(forwardedOptions eq options)
      assert(forwardedClientOptions eq clientOptions)
      assert(forwardedClientOptions.proxy.get eq proxy)
      assert(forwardedClientOptions.sslContext.get eq tls)
    assertEquals(calls.last._1.eventSubscriptions, desired)

  test("owned-client default notice handles one retry and preserves the final upgrade error"):
    val oneRetry =
      ReconnectPolicy.create(maxRetries = 1, initialDelay = 1.millis, jitterFraction = 0.0).toOption.get
    val attempts                              = new java.util.concurrent.atomic.AtomicInteger()
    def reject(socket: java.net.Socket): Unit =
      val headers = LocalWebSocketPeer.rejectUpgrade(socket = socket, status = "503 Service Unavailable")
      assert(headers.toLowerCase.contains("upgrade: websocket"))
      val _ = attempts.incrementAndGet()
    val started = System.nanoTime()
    val result  = LocalWebSocketPeer.runAll(scripts = List(reject, reject)): uri =>
      ZioReconnectingObsClient.run(
        config        = ObsConfig(uri = uri, connectionTimeout = 1.second),
        policy        = oneRetry,
        clientOptions = JdkClientOptions(),
      ): (_, _) =>
        fail("Rejected upgrades must not reach the session callback")
    assertEquals(result, Left(ObsError.Transport(message = "WebSocket upgrade rejected")))
    assertEquals(attempts.get(), 2)
    assert(System.nanoTime() - started < 6.seconds.toNanos)

  test("defaulted and explicit clientOptions both preserve config and backend option validation"):
    val invalid    = ObsConfig(uri = "http://invalid")
    val invalidUri = Left(
      ObsError.InvalidConfiguration(message = "Expected ws/wss URI with host, without credentials, query or fragment")
    )
    val clientOptions = JdkClientOptions()
    assertEquals(
      ZioReconnectingObsClient.run(config = invalid, policy = policy): (_, _) =>
        ReconnectDecision.Complete(value = ()),
      invalidUri,
    )
    assertEquals(
      ZioReconnectingObsClient.run(config = invalid, policy = policy, clientOptions = clientOptions): (_, _) =>
        ReconnectDecision.Complete(value = ()),
      invalidUri,
    )
    val invalidOptions = ZioOptions(writeTimeout = Duration.Zero)
    val result         = ZioReconnectingObsClient.run(
      config        = ObsConfig(),
      policy        = policy,
      timing        = immediate,
      onNotice      = _ => fail("Invalid backend options must not connect"),
      options       = invalidOptions,
      clientOptions = clientOptions,
    ): (_, _) =>
      ReconnectDecision.Complete(value = ())
    assertEquals(result, Left(ObsError.InvalidConfiguration(message = "Write deadline must be positive")))

  test("default connector uses the live ZIO client"):
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.identify(socket        = socket)
      LocalWebSocketPeer.answerDiscovery(socket = socket)
      LocalWebSocketPeer.expectClose(socket     = socket)

    val connector = ZioReconnectingObsClient.connector(
      options       = ZioOptions(),
      clientOptions = JdkClientOptions(),
    )
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      connector.connect(config = ObsConfig(uri = uri))(_ => "connected")
    assertEquals(result, Right("connected"))

  test("injected backend validates config and backend options before any attempt or notice"):
    val backend = HttpClientZioBackend.stub.whenAnyRequest
      .thenRespondF((_: GenericRequest[?, ?]) => fail("Invalid inputs must not open a connection"))
    val invalidConfig = ObsConfig(uri = "http://invalid")
    val invalidUri    = Left(
      ObsError.InvalidConfiguration(message = "Expected ws/wss URI with host, without credentials, query or fragment")
    )
    assertEquals(
      ZioReconnectingObsClient.withBackend(
        backend         = backend,
        config          = invalidConfig,
        abortConnection = () => fail("Invalid config must not abort"),
        policy          = policy,
        timing          = immediate,
        onNotice        = _ => fail("Invalid config must not notify"),
      ): (_, _) =>
        ReconnectDecision.Complete(value = ()),
      invalidUri,
    )
    val invalidOptions = ZioOptions(writeTimeout = Duration.Zero)
    assertEquals(
      ZioReconnectingObsClient.withBackend(
        backend         = backend,
        config          = ObsConfig(),
        abortConnection = () => fail("Invalid options must not abort"),
        policy          = policy,
        timing          = immediate,
        onNotice        = _ => fail("Invalid options must not notify"),
        options         = invalidOptions,
      ): (_, _) =>
        ReconnectDecision.Complete(value = ()),
      Left(ObsError.InvalidConfiguration(message = "Write deadline must be positive")),
    )

  test("injected backend reconnects across retries with explicit options, timing, and notice handling"):
    val options = ZioOptions(
      writeTimeout = 2.seconds,
      headers      = HandshakeHeaders.create(entries = Vector("X-Reconnect" -> "retained")).toOption.get,
    )
    val transient = ObsError.Transport(message = "stream interrupted")
    val desired   = EventSubscriptions.fromLong(value = 65536).toOption.get
    val aborts    = new AtomicInteger()
    var notices   = Vector.empty[ReconnectNotice]
    val seenReqs  = new ConcurrentLinkedQueue[String]()

    def reject(socket: java.net.Socket): Unit =
      val headers = LocalWebSocketPeer.rejectUpgrade(socket = socket, status = "503 Service Unavailable")
      val _       = seenReqs.add(headers)

    def serve(socket: java.net.Socket): Unit =
      val headers       = LocalWebSocketPeer.readHeaders(socket = socket)
      val _             = seenReqs.add(headers)
      LocalWebSocketPeer.acceptUpgrade(socket       = socket, request = headers)
      LocalWebSocketPeer.send(socket                = socket, text    = LocalWebSocketPeer.Hello)
      LocalWebSocketPeer.acknowledgeIdentify(socket = socket)
      LocalWebSocketPeer.answerDiscovery(socket     = socket)
      LocalWebSocketPeer.expectClose(socket         = socket)

    def abort(): Unit =
      val _ = aborts.incrementAndGet()

    val result = resourceScope:
      val client = useInScope(
        JdkClientOptions().buildChecked(connectionTimeout = 1.second).toOption.get
      )(_.shutdownNow())
      val backend = HttpClientZioBackend.usingClient(client = client)
      LocalWebSocketPeer.runAll(scripts = List(reject, serve, serve)): uri =>
        ZioReconnectingObsClient.withBackend(
          backend         = backend,
          config          = ObsConfig(uri = uri, connectionTimeout = 1.second),
          abortConnection = () => abort(),
          policy          = policy,
          timing          = immediate,
          onNotice        = notice => notices = notices :+ notice,
          options         = options,
        ): (generation, _) =>
          if generation.value == 2L then
            ReconnectDecision.Retry(cause       = transient, desiredSubscriptions = desired)
          else ReconnectDecision.Complete(value = generation.value)

    assertEquals(result, Right(3L))
    assert(aborts.get() >= 2)
    val requests = seenReqs.asScala.toVector
    assertEquals(requests.size, 3)
    assert(requests.forall(_.toLowerCase.contains("x-reconnect: retained")))
    assertEquals(notices.size, 5)
    assertEquals(notices(0).isInstanceOf[ReconnectNotice.RetryScheduled], true)
    assert(
      notices(1) match
        case ReconnectNotice.Connected(generation) => generation.value == 2L
        case _                                     => false
    )
    assertEquals(notices(2).isInstanceOf[ReconnectNotice.EventGap], true)
    assertEquals(notices(3).isInstanceOf[ReconnectNotice.RetryScheduled], true)
    assert(
      notices(4) match
        case ReconnectNotice.Reconnected(generation, previous) => generation.value == 3L && previous.value == 2L
        case _                                                 => false
    )

  test("injected backend uses defaulted timing, notice, and options on a live session"):
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.identify(socket        = socket)
      LocalWebSocketPeer.answerDiscovery(socket = socket)
      LocalWebSocketPeer.expectClose(socket     = socket)

    val result = resourceScope:
      val client = useInScope(
        JdkClientOptions().buildChecked(connectionTimeout = 1.second).toOption.get
      )(_.shutdownNow())
      val backend = HttpClientZioBackend.usingClient(client = client)
      LocalWebSocketPeer.run(server = serve): uri =>
        ZioReconnectingObsClient.withBackend(
          backend         = backend,
          config          = ObsConfig(uri = uri, connectionTimeout = 1.second),
          abortConnection = () => (),
          policy          = policy,
        ): (_, _) =>
          ReconnectDecision.Complete(value = "connected")

    assertEquals(result, Right("connected"))
