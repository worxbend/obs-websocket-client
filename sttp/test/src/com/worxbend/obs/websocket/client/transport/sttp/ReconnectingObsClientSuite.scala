package com.worxbend.obs.websocket.client.transport.sttp

import _root_.sttp.client4.GenericRequest
import _root_.sttp.client4.httpclient.HttpClientSyncBackend
import _root_.sttp.client4.testing.WebSocketSyncBackendStub
import com.worxbend.obs.websocket.client.protocol.Event
import com.worxbend.obs.websocket.client.reconnect.{
  ReconnectDecision,
  ReconnectNotice,
  ReconnectPolicy,
  ReconnectTiming,
}
import com.worxbend.obs.websocket.client.transport.{HandshakeHeaders, JdkClientOptions}
import com.worxbend.obs.websocket.client.{EventSubscriptions, Next, ObsConfig, ObsError}
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import munit.FunSuite
import ox.{resourceScope, useInScope}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

class ReconnectingObsClientSuite extends FunSuite:
  private val policy =
    ReconnectPolicy.create(maxRetries = 3, initialDelay = 1.millis, jitterFraction = 0.0).toOption.get
  private val immediate = ReconnectTiming(nextJitter = () => 0.5, sleep = _ => ())

  test("documented event-recovery example compiles and validates config before connecting"):
    def nextSceneChange(config: ObsConfig): Either[ObsError, Event] =
      ReconnectPolicy
        .create()
        .flatMap: policy =>
          ReconnectingObsClient.run(config = config, policy = policy): (_, session) =>
            session.withEvents(eventTypes = Set("CurrentProgramSceneChanged"))(use = _.next()) match
              case Right(Next.Item(event))   => ReconnectDecision.Complete(value = event)
              case Right(Next.Failed(error)) =>
                ReconnectDecision.Retry(cause = error, desiredSubscriptions = config.eventSubscriptions)
              case Right(Next.Ended) =>
                ReconnectDecision.Retry(cause = ObsError.Closed, desiredSubscriptions = config.eventSubscriptions)
              case Left(error) =>
                ReconnectDecision.Retry(cause = error, desiredSubscriptions = config.eventSubscriptions)
    assertEquals(
      nextSceneChange(config = ObsConfig(uri = "http://invalid")),
      Left(
        ObsError.InvalidConfiguration(message = "Expected ws/wss URI with host, without credentials, query or fragment")
      ),
    )

  test("injected backend validates config and backend options before any attempt or notice"):
    val backend = WebSocketSyncBackendStub.whenAnyRequest
      .thenRespondF((_: GenericRequest[?, ?]) => fail("Invalid inputs must not open a connection"))
    val invalidConfig = ObsConfig(uri = "http://invalid")
    val invalidUri    = Left(
      ObsError.InvalidConfiguration(message = "Expected ws/wss URI with host, without credentials, query or fragment")
    )
    assertEquals(
      ReconnectingObsClient.withBackend(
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
    val invalidOptions = SttpOptions(writeTimeout = Duration.Zero)
    assertEquals(
      ReconnectingObsClient.withBackend(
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
    val options = SttpOptions(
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
      val backend = HttpClientSyncBackend.usingClient(client)
      LocalWebSocketPeer.runAll(scripts = List(reject, serve, serve)): uri =>
        ReconnectingObsClient.withBackend(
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
      val backend = HttpClientSyncBackend.usingClient(client)
      LocalWebSocketPeer.run(server = serve): uri =>
        ReconnectingObsClient.withBackend(
          backend         = backend,
          config          = ObsConfig(uri = uri, connectionTimeout = 1.second),
          abortConnection = () => (),
          policy          = policy,
        ): (_, _) =>
          ReconnectDecision.Complete(value = "connected")

    assertEquals(result, Right("connected"))
