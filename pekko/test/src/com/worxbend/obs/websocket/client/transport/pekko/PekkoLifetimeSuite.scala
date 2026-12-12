package com.worxbend.obs.websocket.client.transport.pekko

import com.worxbend.obs.websocket.client.{ConnectionState, ObsConfig, ObsError}
import com.worxbend.obs.websocket.client.transport.sttp.LocalWebSocketPeer
import com.worxbend.obs.websocket.client.transport.sttp.LocalWebSocketPeer.Opcode
import java.net.{Socket, SocketException, SocketTimeoutException}
import munit.FunSuite
import org.apache.pekko.Done
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.model.ws.{BinaryMessage, Message, TextMessage}
import org.apache.pekko.stream.{KillSwitches, Materializer, SharedKillSwitch}
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.apache.pekko.util.ByteString
import ox.{sleep, timeout}
import scala.concurrent.Promise
import scala.concurrent.duration.*
import sttp.client4.{basicRequest, BackendOptions}
import sttp.client4.pekkohttp.{PekkoHttpBackend, PekkoHttpClient}
import sttp.client4.ws.async.asWebSocketAlwaysUnsafe
import sttp.model.Uri

/** Real RFC6455/TCP peer assertions made before the session callback exits: teardown must not hide broken abort. */
class PekkoLifetimeSuite extends FunSuite:
  test("a quiet native session outlives acquisition timeout with no read-idle policy"):
    val acquisition = 1.second
    val quietWindow = acquisition + 400.millis
    val quiet       = Promise[Unit]()
    val result      = LocalWebSocketPeer.run(server = socket =>
      identifyAndDiscover(socket)
      socket.setSoTimeout(quietWindow.toMillis.toInt)
      val _ = intercept[SocketTimeoutException](socket.getInputStream.read())
      val _ = quiet.success(())
      socket.setSoTimeout(3000)
      completeClose(socket)): uri =>
      PekkoObsClient.connect(config = ObsConfig(uri = uri, connectionTimeout = acquisition)): session =>
        PekkoRunner.await(quiet.future)
        assertEquals(session.state, Right(ConnectionState.Ready))
    assertEquals(result, Right(()))

  test("native read timeout physically releases TCP while the callback remains alive"):
    val entered  = Promise[Unit]()
    val released = Promise[Unit]()
    val result   = LocalWebSocketPeer.run(server = socket =>
      identifyAndDiscover(socket)
      PekkoRunner.await(entered.future)
      awaitRelease(socket)
      val _ = released.success(())): uri =>
      PekkoObsClient.connect(
        config  = ObsConfig(uri = uri, connectionTimeout = 4.seconds),
        options = PekkoOptions(readIdleTimeout = Some(300.millis)),
      ): session =>
        val _ = entered.success(())
        PekkoRunner.await(released.future)
        awaitFailed(() => session.state)
    assertEquals(result, Right(()))

  test("native oversized delivery physically releases TCP while the callback remains alive"):
    val limit    = 1024
    val entered  = Promise[Unit]()
    val released = Promise[Unit]()
    val result   = LocalWebSocketPeer.run(server = socket =>
      identifyAndDiscover(socket)
      PekkoRunner.await(entered.future)
      LocalWebSocketPeer.send(socket, "x" * (limit + 1))
      awaitRelease(socket)
      val _ = released.success(())): uri =>
      PekkoObsClient.connect(config = ObsConfig(uri = uri, maxMessageBytes = limit)): session =>
        val _ = entered.success(())
        PekkoRunner.await(released.future)
        awaitFailed(() => session.state)
    assertEquals(result, Right(()))

  test("a stalled native upgrade is bounded and aborted without terminating a caller-owned system"):
    val system = ActorSystem("pekko-native-acquisition")
    try
      val result = LocalWebSocketPeer.run(server = socket =>
        val _ = LocalWebSocketPeer.readHeaders(socket)
        awaitRelease(socket)): uri =>
        val started = System.nanoTime()
        val outcome = PekkoObsClient.withNativeSystem(
          system  = system,
          config  = ObsConfig(uri = uri, connectionTimeout = 500.millis),
          options = PekkoOptions(),
        )(_ => fail("Upgrade did not complete"))
        assert(System.nanoTime() - started < 3.seconds.toNanos)
        outcome
      assertEquals(result, Left(ObsError.Timeout(operation = "connection")))
      assert(!system.whenTerminated.isCompleted)
      // A new native connection on the SAME system still upgrades and discovers successfully.
      val next = LocalWebSocketPeer.run(server = socket =>
        identifyAndDiscover(socket)
        completeClose(socket)): uri =>
        PekkoObsClient.withNativeSystem(system, ObsConfig(uri = uri), PekkoOptions())(_ => ())
      assertEquals(next, Right(()))
      assert(!system.whenTerminated.isCompleted)
    finally OwnedActorSystem.shutdown(system)

  test("interruption aborts native acquisition before its longer connection deadline"):
    val system = ActorSystem("pekko-native-interruption")
    try
      val result = LocalWebSocketPeer.run(server = socket =>
        val _ = LocalWebSocketPeer.readHeaders(socket)
        awaitRelease(socket)): uri =>
        ox.timeoutOption(1.second):
          PekkoObsClient.withNativeSystem(system, ObsConfig(uri = uri, connectionTimeout = 5.seconds), PekkoOptions())(
            _ => fail("Upgrade did not complete")
          )
      assertEquals(result, None)
      assert(!system.whenTerminated.isCompleted)
    finally OwnedActorSystem.shutdown(system)

  test("native graceful Close is delivered but bounded when the peer never replies"):
    val result = LocalWebSocketPeer.run(server = socket =>
      identifyAndDiscover(socket)
      LocalWebSocketPeer.expectClose(socket = socket)
      awaitRelease(socket)): uri =>
      PekkoObsClient.connect(config = ObsConfig(uri = uri, shutdownTimeout = 200.millis))(_ => ())
    assertEquals(result, Right(()))

  test("aborting one native connection leaves another live connection on the same system usable"):
    val system = ActorSystem("pekko-native-isolation")
    try
      val result = LocalWebSocketPeer.run(server = socket =>
        identifyAndDiscover(socket)
        LocalWebSocketPeer.answerDiscovery(socket)
        completeClose(socket)): uri =>
        PekkoObsClient.withNativeSystem(system, ObsConfig(uri = uri), PekkoOptions()): healthy =>
          val stalled = LocalWebSocketPeer.run(server = socket =>
            val _ = LocalWebSocketPeer.readHeaders(socket)
            awaitRelease(socket)): stalledUri =>
            PekkoObsClient.withNativeSystem(
              system,
              ObsConfig(uri = stalledUri, connectionTimeout = 500.millis),
              PekkoOptions(),
            )(_ => fail("Upgrade did not complete"))
          assertEquals(stalled, Left(ObsError.Timeout(operation = "connection")))
          assertEquals(healthy.state, Right(ConnectionState.Ready))
          assert(healthy.rawRequest(requestType = "GetVersion").isRight)
      assertEquals(result, Right(()))
    finally OwnedActorSystem.shutdown(system)

  test("injected native factory reaches the callback and closes without owning the shared system"):
    val system    = ActorSystem("pekko-injected-native-success")
    val callbacks = new java.util.concurrent.atomic.AtomicInteger()
    val aborts    = new java.util.concurrent.atomic.AtomicInteger()
    try
      val result = LocalWebSocketPeer.run(server = socket =>
        identifyAndDiscover(socket)
        completeClose(socket)): uri =>
        val config     = ObsConfig(uri = uri, connectionTimeout = 3.seconds)
        val connection = PekkoConnectionFactory.create(
          system            = system,
          connectionTimeout = 1.second,
          maxMessageBytes   = config.maxMessageBytes,
        )
        // The injected factory independently bounds acquisition, including an upgrade that never answers.
        val deadline = system.scheduler.scheduleOnce(2.seconds)(connection.abort())(using system.dispatcher)
        try
          PekkoObsClient.withBackend(
            backend         = connection.backend,
            config          = config,
            abortConnection = () =>
              // withBackend has no native awaitClosed hook. Allow the enqueued Close to reach the wire before
              // force-aborting, but never let an unresponsive peer keep this abort pending indefinitely.
              val _ = ox.timeoutOption(500.millis)(connection.awaitClosed())
              val _ = aborts.incrementAndGet()
              connection.abort(),
          ): session =>
            val _ = deadline.cancel()
            val _ = callbacks.incrementAndGet()
            assertEquals(session.state, Right(ConnectionState.Ready))
            "callback-result"
        finally
          val _ = deadline.cancel()
          connection.abort()
          connection.abort() // Per-connection destruction remains idempotent.
      assertEquals(result, Right("callback-result"))
      assertEquals(callbacks.get(), 1)
      assert(aborts.get() >= 1)
      assert(!system.whenTerminated.isCompleted)
      val next = LocalWebSocketPeer.run(server = socket =>
        identifyAndDiscover(socket)
        completeClose(socket)): uri =>
        PekkoObsClient.withNativeSystem(system, ObsConfig(uri = uri), PekkoOptions())(_ => "still-owned")
      assertEquals(next, Right("still-owned"))
      assert(!system.whenTerminated.isCompleted)
    finally OwnedActorSystem.shutdown(system)

  test("native factory delegates ordinary HTTP requests to a real local HTTP peer"):
    val system = ActorSystem("pekko-native-http-delegation")
    // Plain HTTP responses never pass the inbound WebSocket bound, so this test leaves it unbounded.
    val connection =
      PekkoConnectionFactory.create(system = system, connectionTimeout = 1.second, maxMessageBytes = Int.MaxValue)
    try
      val result = LocalWebSocketPeer.run(server = socket =>
        val headers = LocalWebSocketPeer.readHeaders(socket)
        assert(headers.startsWith("GET /delegated?check=1 HTTP/1.1\r\n"))
        socket.getOutputStream.write(
          "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 9\r\nConnection: close\r\n\r\ndelegated"
            .getBytes(java.nio.charset.StandardCharsets.UTF_8)
        )
        socket.getOutputStream.flush()): uri =>
        val httpUri = Uri.parse(uri.replace("ws://", "http://") + "/delegated?check=1").toOption.get
        PekkoRunner.await(basicRequest.get(httpUri).readTimeout(1.second).send(connection.backend))
      assertEquals(result.code, sttp.model.StatusCode.Ok)
      assertEquals(result.body, Right("delegated"))
      assert(!system.whenTerminated.isCompleted)
    finally
      connection.abort()
      OwnedActorSystem.shutdown(system)

  test("a native TCP reset mid-session surfaces as the retryable I/O error"):
    val limit      = 1024
    val system     = ActorSystem("pekko-native-reset")
    val connection =
      PekkoConnectionFactory.create(system = system, connectionTimeout = 1.second, maxMessageBytes = limit)
    try
      val result = LocalWebSocketPeer.run(server = socket =>
        LocalWebSocketPeer.upgrade(socket)
        socket.setSoLinger(true, 0) // Linger 0 turns close() into an RST instead of a FIN.
        socket.close()): uri =>
        val socket = PekkoRunner.await(
          basicRequest.get(Uri.unsafeParse(uri)).response(asWebSocketAlwaysUnsafe).send(connection.backend)
        )
        val transport = new PekkoTransport(
          socket          = socket.body,
          maxMessageBytes = limit,
          shutdownTimeout = 200.millis,
          abortConnection = () => connection.abort(),
        )
        timeout(2.seconds)(transport.receive())
      assertEquals(result, Left(ObsError.Transport(message = "WebSocket I/O failed")))
    finally
      connection.abort()
      OwnedActorSystem.shutdown(system)

  test("a native oversized message in many fragments fails as too large and releases TCP"):
    val limit        = 1024
    val fragmentSize = 64
    val fragments    = Vector.fill(4 * limit / fragmentSize)("x" * fragmentSize) // 4x the byte limit in total
    val result       = LocalWebSocketPeer.run(server = socket =>
      LocalWebSocketPeer.identify(socket)
      val _ = LocalWebSocketPeer.receive(socket) // discovery GetVersion, withheld
      fragments.zipWithIndex.foreach: (fragment, index) =>
        LocalWebSocketPeer.send(
          socket        = socket,
          text          = fragment,
          opcode        = if index == 0 then Opcode.Text else Opcode.Continuation,
          finalFragment = index == fragments.size - 1,
        )
      awaitRelease(socket)): uri =>
      PekkoObsClient.connect(config = ObsConfig(uri = uri, maxMessageBytes = limit))(use =
        _ =>
          fail(message = "discovery is withheld; the callback must not run")
      )
    assertEquals(result, Left(ObsError.MessageTooLarge(message = "Incoming message exceeds configured byte limit")))

  test("native inbound bounding retains limit plus one char of a streamed message and passes small ones whole"):
    val system = ActorSystem("pekko-native-inbound-bound")
    try
      given Materializer                                           = Materializer(system)
      def bounded(maxMessageBytes: Int, message: Message): Message =
        PekkoRunner.await(future =
          Source
            .single(message)
            .via(PekkoConnectionFactory.boundIncoming(maxMessageBytes = maxMessageBytes))
            .runWith(Sink.head)
        )
      assertEquals(
        bounded(maxMessageBytes = 8, message = TextMessage(Source(List.fill(100)("abc")))),
        TextMessage.Strict("abcabcabc"),
      )
      assertEquals(
        bounded(maxMessageBytes = 8, message = TextMessage(Source(List("ab", "cd")))),
        TextMessage.Strict("abcd"),
      )
      assertEquals(
        bounded(maxMessageBytes = Int.MaxValue, message = TextMessage(Source(List("ab", "cd")))),
        TextMessage.Strict("abcd"),
      )
      assertEquals(
        bounded(maxMessageBytes = 8, message = BinaryMessage(Source.single(ByteString(1, 2)))),
        BinaryMessage.Strict(ByteString.empty),
      )
    finally OwnedActorSystem.shutdown(system = system)

  test("awaiting native termination ignores a failed stream outcome"):
    val failed = scala.concurrent.Future.failed(new java.io.IOException("stream failed"))
    PekkoConnectionFactory.awaitTermination(failed)

  test("compatibility create forwarder opens and closes a WebSocket connection"):
    val system     = ActorSystem(name = "pekko-compat-create")
    val connection = PekkoConnectionFactory.create(system = system, connectionTimeout = 1.second)
    try
      val result = LocalWebSocketPeer.run(server = socket =>
        identifyAndDiscover(socket)
        completeClose(socket)): uri =>
        PekkoObsClient.withBackend(
          backend         = connection.backend,
          config          = ObsConfig(uri = uri),
          abortConnection = () =>
            val _ = ox.timeoutOption(500.millis)(connection.awaitClosed())
            connection.abort(),
        )(session => session.state)
      assertEquals(result, Right(Right(ConnectionState.Ready)))
      connection.awaitClosed()
    finally
      connection.abort()
      OwnedActorSystem.shutdown(system = system)

  test("compatibility AbortableClient constructor wires kill switch and completion promise"):
    val system = ActorSystem(name = "pekko-compat-abortable-client")
    val kill   = KillSwitches.shared("pekko-compat-abortable-client")
    val closed = Promise[Done]()
    val http   = Class
      .forName("com.worxbend.obs.websocket.client.transport.pekko.PekkoConnectionFactory$AbortableClient")
      .getConstructor(classOf[ActorSystem], classOf[SharedKillSwitch], classOf[Promise[Done]])
      .newInstance(system, kill, closed)
      .asInstanceOf[PekkoHttpClient]
    val backend = PekkoHttpBackend.usingClient(
      actorSystem = system,
      options     = BackendOptions.Default.connectionTimeout(1.second),
      http        = http,
    )
    try
      val result = LocalWebSocketPeer.run(server = socket =>
        identifyAndDiscover(socket)
        completeClose(socket)): uri =>
        PekkoObsClient.withBackend(
          backend         = backend,
          config          = ObsConfig(uri = uri),
          abortConnection = () =>
            val _ = ox.timeoutOption(500.millis)(PekkoConnectionFactory.awaitTermination(termination = closed.future))
            kill.abort(new java.io.IOException("WebSocket connection aborted")),
        )(session => session.state)
      assertEquals(result, Right(Right(ConnectionState.Ready)))
      assertEquals(PekkoRunner.await(future = closed.future), Done)
    finally
      kill.abort(new java.io.IOException("WebSocket connection aborted"))
      val _ = PekkoRunner.await(future = backend.close())
      OwnedActorSystem.shutdown(system = system)

  private def identifyAndDiscover(socket: Socket): Unit =
    LocalWebSocketPeer.identify(socket)
    LocalWebSocketPeer.answerDiscovery(socket)

  private def completeClose(socket: Socket): Unit =
    LocalWebSocketPeer.expectClose(socket = socket)
    LocalWebSocketPeer.sendClose(socket, 1000)
    socket.shutdownOutput()
    awaitRelease(socket)

  /** Drain until actual FIN/RST. Receiving a Close frame alone is NOT proof of physical socket release. */
  private def awaitRelease(socket: Socket): Unit =
    socket.setSoTimeout(2000)
    try
      while socket.getInputStream.read() != -1 do ()
    catch case _: SocketException => ()

  private def awaitFailed(state: () => Either[ObsError, ConnectionState]): Unit = timeout(2.seconds):
    while state() != Right(ConnectionState.Failed) do sleep(5.millis)
