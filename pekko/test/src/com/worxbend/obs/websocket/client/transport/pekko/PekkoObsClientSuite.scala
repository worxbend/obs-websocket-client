package com.worxbend.obs.websocket.client.transport.pekko

import com.worxbend.obs.websocket.client.protocol.Protocol
import com.worxbend.obs.websocket.client.reconnect.{ReconnectDecision, ReconnectPolicy}
import com.worxbend.obs.websocket.client.transport.sttp.LocalWebSocketPeer
import com.worxbend.obs.websocket.client.{ObsConfig, ObsError}
import munit.FunSuite
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import sttp.client4.pekkohttp.PekkoHttpBackend

/** Pekko-specific client cases; the cross-backend wire contract lives in [[PekkoContractSuite]]. */
class PekkoObsClientSuite extends FunSuite:
  private val OwnedSystemName = (java.util.regex.Pattern.quote(PekkoObsClient.SystemNamePrefix) + "(\\d+)").r

  /** Names of the owned actor systems that still have live threads. */
  private def ownedSystemNames(): Set[String] =
    Thread.getAllStackTraces.keySet.asScala.toSet.flatMap(thread => OwnedSystemName.findFirstIn(thread.getName))

  private def systemId(name: String): Long = name.stripPrefix(PekkoObsClient.SystemNamePrefix).toLong

  private def eventually(within: FiniteDuration)(condition: => Boolean): Boolean =
    val deadline = within.fromNow
    while !condition && deadline.hasTimeLeft() do Thread.sleep(5)
    condition

  private def identifyDiscoverAndClose(socket: java.net.Socket): Unit =
    LocalWebSocketPeer.identify(socket        = socket)
    LocalWebSocketPeer.answerDiscovery(socket = socket)
    assertEquals(LocalWebSocketPeer.receive(socket = socket)._1, 8)

  test("injected backend entrypoint rejects malformed URI as configuration"):
    val backend = PekkoHttpBackend()
    try
      val result = PekkoObsClient.withBackend(
        backend         = backend,
        config          = ObsConfig(uri = "ws://localhost:invalid"),
        abortConnection = () => fail("No connection acquired"),
      )(_ => ())
      assertEquals(
        result,
        Left(
          ObsError.InvalidConfiguration(message =
            "Expected ws/wss URI with host, without credentials, query or fragment"
          )
        ),
      )
    finally
      val _ = PekkoRunner.await(future = backend.close())

  test("injected backend entrypoint validates transport options"):
    val backend = PekkoHttpBackend()
    try
      assertEquals(
        PekkoObsClient.withBackend(
          backend         = backend,
          config          = ObsConfig(),
          abortConnection = () => fail("No connection acquired"),
          options         = PekkoOptions(writeTimeout = Duration.Zero),
        )(_ => ()),
        Left(ObsError.InvalidConfiguration(message = "Write deadline must be positive")),
      )
    finally
      val _ = PekkoRunner.await(future = backend.close())

  test("residual sttp URI parse failures are configuration errors"):
    assertEquals(
      PekkoObsClient.websocketUri(config = ObsConfig(uri = "ws://localhost:invalid")),
      Left(ObsError.InvalidConfiguration(message = "Invalid WebSocket URI")),
    )
    assert(PekkoObsClient.websocketUri(config = ObsConfig()).isRight)

  test("invalid options build no actor system"):
    val before = PekkoObsClient.newSystemName()
    val result = PekkoObsClient.connect(
      config  = ObsConfig(),
      options = PekkoOptions(writeTimeout = Duration.Zero),
    )(_ => ())
    assertEquals(result, Left(ObsError.InvalidConfiguration(message = "Write deadline must be positive")))
    val after = PekkoObsClient.newSystemName()
    assertEquals(systemId(name = after), systemId(name = before) + 1, "Validation must precede actor system allocation")

  test("reconnect with invalid config builds no actor system"):
    val before = PekkoObsClient.newSystemName()
    val result = PekkoReconnectingObsClient.run(
      config = ObsConfig(uri = "ws://localhost:invalid"),
      policy = ReconnectPolicy.create(maxRetries = 0).toOption.get,
    )((_, _) => ReconnectDecision.Complete(value = ()))
    assertEquals(
      result,
      Left(
        ObsError.InvalidConfiguration(message =
          "Expected ws/wss URI with host, without credentials, query or fragment"
        )
      ),
    )
    val after = PekkoObsClient.newSystemName()
    assertEquals(systemId(name = after), systemId(name = before) + 1)

  test("reconnect with invalid options builds no actor system"):
    val before = PekkoObsClient.newSystemName()
    val result = PekkoReconnectingObsClient.run(
      config  = ObsConfig(),
      policy  = ReconnectPolicy.create(maxRetries = 0).toOption.get,
      options = PekkoOptions(writeTimeout = Duration.Zero),
    )((_, _) => ReconnectDecision.Complete(value = ()))
    assertEquals(result, Left(ObsError.InvalidConfiguration(message = "Write deadline must be positive")))
    val after = PekkoObsClient.newSystemName()
    assertEquals(systemId(name = after), systemId(name = before) + 1)

  test("owned actor system names are unique"):
    val first  = PekkoObsClient.newSystemName()
    val second = PekkoObsClient.newSystemName()
    assert(first != second)
    assert(first.startsWith(PekkoObsClient.SystemNamePrefix))

  test("a wedged actor system does not pin the closing scope past the termination timeout"):
    val system = org.apache.pekko.actor.ActorSystem(name = "pekko-wedged")
    val gate   = new java.util.concurrent.Semaphore(0)
    val _      = system.actorOf(
      org.apache.pekko.actor.Props(new org.apache.pekko.actor.Actor:
        override def postStop(): Unit           = gate.acquire()
        def receive: PartialFunction[Any, Unit] = { case _ => () })
    )
    try
      val start = System.nanoTime()
      PekkoObsClient.shutdownSystem(system = system, timeout = 100.millis)
      assert(System.nanoTime() - start < 2.seconds.toNanos, "An expired termination wait must proceed")
    finally
      gate.release(10)
      val _ = PekkoRunner.await(future = system.whenTerminated)

  test("the owned actor system terminates when the connection closes"):
    val result = LocalWebSocketPeer.run(server = identifyDiscoverAndClose): uri =>
      PekkoObsClient.connect(config = ObsConfig(uri = uri))(_ => ())
    assertEquals(result, Right(()))
    assert(
      eventually(within = 2.seconds)(condition = ownedSystemNames().isEmpty),
      "The owned actor system must terminate and release its threads",
    )

  test("reconnect generations share one owned actor system, terminated after run returns"):
    val policy = ReconnectPolicy
      .create(maxRetries = 3, initialDelay = 1.millis, maxDelay = 4.millis, jitterFraction = 0.0)
      .toOption
      .get
    var seen   = Vector.empty[Set[String]]
    val result = LocalWebSocketPeer.runAll(scripts = List(identifyDiscoverAndClose, identifyDiscoverAndClose)): uri =>
      val config = ObsConfig(uri = uri)
      PekkoReconnectingObsClient.run(config = config, policy = policy): (generation, _) =>
        seen = seen :+ ownedSystemNames()
        if generation.value == 1 then
          ReconnectDecision.Retry(
            cause                = ObsError.Transport(message = "drop"),
            desiredSubscriptions = config.eventSubscriptions,
          )
        else ReconnectDecision.Complete(value = generation.value)
    assertEquals(result, Right(2L))
    assertEquals(seen.size, 2)
    assertEquals(seen.map(_.size), Vector(1, 1), s"one live owned system per generation: $seen")
    assertEquals(seen(0), seen(1), "generations must share one actor system")
    assert(
      eventually(within = 2.seconds)(condition = ownedSystemNames().isEmpty),
      s"owned actor system must terminate after run returns: ${ownedSystemNames()}",
    )

  test("a peer normal close completes with the synthetic code 1000"):
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.identify(socket = socket)
      assertEquals(Protocol.decode(text = LocalWebSocketPeer.receive(socket = socket)._2).toOption.get.op, 6)
      LocalWebSocketPeer.send(socket = socket, text = "", opcode = 8)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      PekkoObsClient.connect(config = ObsConfig(uri = uri))(use = _.rawRequest(requestType = "GetVersion"))
    assertEquals(result, Left(ObsError.Transport(message = "WebSocket closed", closeCode = Some(1000))))

  test("caller-owned backend and actor system remain usable after a rejected connection"):
    val system = org.apache.pekko.actor.ActorSystem(name = "pekko-caller-owned")
    try
      val backend                               = PekkoHttpBackend.usingActorSystem(actorSystem = system)
      def reject(socket: java.net.Socket): Unit =
        val _ = LocalWebSocketPeer.rejectUpgrade(socket = socket, status = "403 Forbidden")
      for _ <- 1 to 2 do
        val result = LocalWebSocketPeer.run(server = reject): uri =>
          PekkoObsClient.withBackend(
            backend         = backend,
            config          = ObsConfig(uri = uri),
            abortConnection = () => fail("No connection acquired"),
          )(_ => ())
        assertEquals(result, Left(ObsError.Transport(message = "WebSocket upgrade rejected")))
    finally
      val _ = system.terminate()
      val _ = PekkoRunner.await(future = system.whenTerminated)
