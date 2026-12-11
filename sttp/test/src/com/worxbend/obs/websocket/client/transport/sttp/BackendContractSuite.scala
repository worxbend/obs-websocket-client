package com.worxbend.obs.websocket.client.transport.sttp

import com.worxbend.obs.websocket.client.protocol.{JsonObject, JsonValue, Protocol}
import com.worxbend.obs.websocket.client.reconnect.{
  ConnectionGeneration,
  ReconnectDecision,
  ReconnectNotice,
  ReconnectPolicy,
}
import com.worxbend.obs.websocket.client.transport.TransportErrors
import com.worxbend.obs.websocket.client.transport.sttp.LocalWebSocketPeer.{ObsOp, Opcode}
import com.worxbend.obs.websocket.client.{ObsConfig, ObsError, ObsSession}
import munit.FunSuite
import ox.{fork, forkCancellable, supervised}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.concurrent.duration.*

/** Cross-backend wire contract: every published backend adapter must pass these cases against a scripted local peer.
  * Concrete subclasses in each adapter's test module bind the backend's options type, entrypoints, and documented
  * divergences (upgrade-rejection wording, close-code surfacing, teardown style). Coverage attribution follows the
  * production module because each adapter's own test JVM executes the subclass.
  */
abstract class BackendContractSuite extends FunSuite:
  protected def backendName: String
  protected type Options
  protected def defaultOptions: Options
  protected def invalidWriteOptions: Options
  protected def headerOptions(entries: Vector[(String, String)]): Options
  protected def connect[A](config: ObsConfig, options: Options)(use: ObsSession => A): Either[ObsError, A]

  /** The bare entrypoint form, exercising each module's default argument values. */
  protected def connectWithDefaults[A](config: ObsConfig)(use: ObsSession => A): Either[ObsError, A]
  protected def reconnect[A](config: ObsConfig, policy: ReconnectPolicy, onNotice: ReconnectNotice => Unit)(
    use: (ConnectionGeneration, ObsSession) => ReconnectDecision[A]
  ): Either[ObsError, A]

  /** The bare reconnect form, exercising each wrapper's default timing and notice arguments. */
  protected def reconnectWithDefaults[A](config: ObsConfig, policy: ReconnectPolicy)(
    use: (ConnectionGeneration, ObsSession) => ReconnectDecision[A]
  ): Either[ObsError, A]

  /** The reconnect form with explicit transport options, exercising option validation before any connection. */
  protected def reconnectWithOptions[A](config: ObsConfig, policy: ReconnectPolicy, options: Options)(
    use: (ConnectionGeneration, ObsSession) => ReconnectDecision[A]
  ): Either[ObsError, A]

  /** OkHttp maps handshake rejections differently; every other adapter shares the default. */
  protected def upgradeRejectionMessage: String = "WebSocket upgrade rejected"

  /** A shielded upgrade may finish as a transport failure after the deadline wins the race. */
  protected def silentUpgradeFailure: ObsError = ObsError.Timeout(operation = "connection")

  /** What an empty-payload peer close surfaces as: Pekko synthesizes 1000; JDK-backed adapters surface the
    * protocol-level no-status code.
    */
  protected def expectedCleanCloseCode: Option[Int]

  /** What a Hello carrying malformed UTF-8 surfaces as. The JDK client fails the receive with `ProtocolException`,
    * which the JDK-backed adapters redact to the I/O transport error.
    */
  protected def malformedUtf8Error: ObsError = TransportErrors.IoFailed

  /** The Close status the client sends after malformed UTF-8, or `None` when the backend tears down without one (the
    * JDK-backed adapters abort the connection before any Close reaches the wire).
    */
  protected def malformedUtf8CloseCode: Option[Int] = None

  /** Pekko's per-connection physical abort can end teardown in an RST instead of a FIN. */
  protected def tolerateResetTeardown: Boolean = false

  private def assertTcpReleased(socket: java.net.Socket): Unit =
    // This peer withholds its Close reply. Observe beyond the default three-second graceful-close budget,
    // rather than racing the adapter's required physical abort at exactly that deadline.
    socket.setSoTimeout(4.seconds.toMillis.toInt)
    try assertEquals(socket.getInputStream.read(), -1)
    catch
      case _: java.net.SocketException =>
        assert(tolerateResetTeardown, s"$backendName teardown must end in FIN, not RST")

  /** A limit-triggered abort force-closes without a graceful Close handshake: accept EOF or a reset, drain a late
    * Close frame, and let the socket timeout fail the test if the connection stays open.
    */
  private def assertAbortedConnection(socket: java.net.Socket): Unit =
    try
      while socket.getInputStream.read() != -1 do ()
    catch case _: java.net.SocketException => ()

  /** JDK-backed adapters can legitimately emit two pongs for one ping (the JDK client answers at the protocol
    * layer and the transport loop answers through its frame mapping), so control frames are skipped here.
    */
  private def respondIdentify(socket: java.net.Socket): Unit =
    var frame = LocalWebSocketPeer.receive(socket = socket)
    while frame._1 == Opcode.Pong do frame = LocalWebSocketPeer.receive(socket = socket)
    assertEquals(Protocol.decode(text = frame._2).rightValue.op, ObsOp.Identify)
    LocalWebSocketPeer.send(socket = socket, text = LocalWebSocketPeer.Identified)

  test(s"$backendName: real WebSocket handshake, fragmented Hello, version discovery, clean scoped close"):
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket = socket)
      LocalWebSocketPeer.send(socket    = socket, text = LocalWebSocketPeer.Hello.take(10), finalFragment = false)
      LocalWebSocketPeer.send(socket = socket, text = LocalWebSocketPeer.Hello.drop(10), opcode = Opcode.Continuation)
      respondIdentify(socket         = socket)
      LocalWebSocketPeer.answerDiscovery(socket = socket, availableRequests = Vector("GetVersion"))
      LocalWebSocketPeer.expectClose(socket     = socket)
      assertTcpReleased(socket                  = socket)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      connect(config = ObsConfig(uri = uri), options = defaultOptions)(use = _.metadata.availableRequests)
    assertEquals(result, Right(Set("GetVersion")))

  test(s"$backendName: a peer ping is answered with a pong"):
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket = socket)
      LocalWebSocketPeer.send(socket    = socket, text = "", opcode = Opcode.Ping)
      assertEquals(LocalWebSocketPeer.receive(socket = socket)._1, Opcode.Pong, "The ping must be answered with a pong")
      LocalWebSocketPeer.send(socket            = socket, text = LocalWebSocketPeer.Hello)
      respondIdentify(socket                    = socket)
      LocalWebSocketPeer.answerDiscovery(socket = socket)
      LocalWebSocketPeer.expectClose(socket     = socket)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      connect(config = ObsConfig(uri = uri), options = defaultOptions)(_ => ())
    assertEquals(result, Right(()))

  test(s"$backendName: a peer error close preserves the status code it sent"):
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket = socket)
      LocalWebSocketPeer.send(socket    = socket, text = LocalWebSocketPeer.Hello)
      respondIdentify(socket            = socket)
      // op 6 here is the client's discovery GetVersion
      assertEquals(LocalWebSocketPeer.receiveMessage(socket = socket).op, ObsOp.Request)
      // Code 3328 = 0x0D00; LocalWebSocketPeer payloads are UTF-8, so both bytes must stay ASCII.
      LocalWebSocketPeer.send(socket = socket, text = "\r\u0000", opcode = Opcode.Close)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      connect(
        config  = ObsConfig(uri = uri),
        options = defaultOptions,
      )(use = _ => fail(message = "discovery is withheld; the callback must not run"))
    assertEquals(result, Left(ObsError.Transport(message = "WebSocket closed", closeCode = Some(3328))))

  test(s"$backendName: an oversized inbound message fails fast and tears the connection down"):
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket = socket)
      LocalWebSocketPeer.send(socket    = socket, text = LocalWebSocketPeer.Hello)
      respondIdentify(socket            = socket)
      // op 6 here is the client's discovery GetVersion
      assertEquals(LocalWebSocketPeer.receiveMessage(socket = socket).op, ObsOp.Request)
      LocalWebSocketPeer.send(socket = socket, text = "x" * 512)
      assertAbortedConnection(socket = socket)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      connect(config = ObsConfig(uri = uri, maxMessageBytes = 256), options = defaultOptions)(
        use = _ => fail(message = "discovery is withheld; the callback must not run")
      )
    assertEquals(result, Left(ObsError.MessageTooLarge(message = "Incoming message exceeds configured byte limit")))

  test(s"$backendName: malformed inbound UTF-8 is a typed error and the connection is torn down"):
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket     = socket)
      LocalWebSocketPeer.sendRawText(socket = socket, bytes = Array(0xc3.toByte, 0x28.toByte))
      malformedUtf8CloseCode match
        case Some(expected) =>
          val (opcode, payload) = LocalWebSocketPeer.receiveBytes(socket = socket)
          assertEquals(opcode, Opcode.Close)
          assertEquals(((payload(0) & 255) << 8) | (payload(1) & 255), expected)
        case None => assertAbortedConnection(socket = socket)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      connect(config = ObsConfig(uri = uri), options = defaultOptions)(_ => ())
    assertEquals(result, Left(malformedUtf8Error))

  test(s"$backendName: HTTP upgrade rejection is a typed redacted error"):
    def serve(socket: java.net.Socket): Unit =
      val _ = LocalWebSocketPeer.readHeaders(socket = socket)
      socket.getOutputStream.write(
        "HTTP/1.1 403 Forbidden\r\nContent-Length: 6\r\nConnection: close\r\n\r\nsecret".getBytes(
          java.nio.charset.StandardCharsets.UTF_8
        )
      )
      socket.getOutputStream.flush()
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      connect(config = ObsConfig(uri = uri), options = defaultOptions)(_ => ())
    assertEquals(result, Left(ObsError.Transport(message = upgradeRejectionMessage)))

  test(s"$backendName: non-handshake connection errors are typed and redacted"):
    val result = connectWithDefaults(config = ObsConfig(uri = "ws://127.0.0.1:1"))(_ => ())
    assertEquals(result, Left(ObsError.Transport(message = "WebSocket connection failed")))

  test(s"$backendName: connection deadline bounds acquisition of a silent upgrade and releases TCP"):
    def serve(socket: java.net.Socket): Unit =
      val _ = LocalWebSocketPeer.readHeaders(socket = socket)
      assertTcpReleased(socket = socket)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      connect(config = ObsConfig(uri = uri, connectionTimeout = 100.millis), options = defaultOptions)(_ => ())
    assertEquals(result, Left(silentUpgradeFailure))

  test(s"$backendName: authentication required by the server without a password fails the handshake"):
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket = socket)
      LocalWebSocketPeer.send(
        socket = socket,
        text   =
          """{"op":0,"d":{"obsWebSocketVersion":"5.7.0","rpcVersion":1,"authentication":{"challenge":"c","salt":"s"}}}""",
      )
      LocalWebSocketPeer.expectClose(socket = socket)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      connect(config = ObsConfig(uri = uri), options = defaultOptions)(_ => ())
    assertEquals(result, Left(ObsError.Authentication(message = "Server requires a password")))

  test(s"$backendName: invalid configuration is rejected before any backend resources are built"):
    val config = ObsConfig(uri = "https://localhost")
    assertEquals(
      connect(config = config, options = defaultOptions)(_ => ()),
      Left(config.validate.leftValue),
    )

  test(s"$backendName: invalid transport options are rejected before any backend resources are built"):
    assertEquals(
      connect(config = ObsConfig(), options = invalidWriteOptions)(_ => ()),
      Left(ObsError.InvalidConfiguration(message = "Write deadline must be positive")),
    )

  test(s"$backendName: custom upgrade header reaches a real peer"):
    def reject(socket: java.net.Socket): Unit =
      val headers = LocalWebSocketPeer.rejectUpgrade(socket = socket, status = "403 Forbidden")
      assert(headers.toLowerCase.contains("x-backend: contract\r\n"))
    val options = headerOptions(entries = Vector("X-Backend" -> "contract"))
    val result  = LocalWebSocketPeer.run(server = reject): uri =>
      connect(config = ObsConfig(uri = uri), options = options)(_ => ())
    assertEquals(result, Left(ObsError.Transport(message = upgradeRejectionMessage)))

  test(s"$backendName: positive submillisecond deadlines construct the real backend without truncation errors"):
    val result = connect(
      config  = ObsConfig(uri = "ws://127.0.0.1:1", connectionTimeout = 1.nanosecond),
      options = defaultOptions,
    )(_ => ())
    result match
      case Left(ObsError.Timeout("connection")) | Left(ObsError.Transport("WebSocket connection failed", _)) => ()
      case other => fail(s"expected a connection timeout or connection failure, got $other")

  test(s"$backendName: reconnect entrypoint validates transport options before connecting"):
    val policy = ReconnectPolicy.create(maxRetries = 0).rightValue
    assertEquals(
      reconnectWithOptions(config = ObsConfig(), policy = policy, options = invalidWriteOptions)((_, _) =>
        ReconnectDecision.Complete(value = ())
      ),
      Left(ObsError.InvalidConfiguration(message = "Write deadline must be positive")),
    )

  test(s"$backendName: opt-in reconnect entrypoint owns a real connection with defaults"):
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket         = socket)
      LocalWebSocketPeer.send(socket            = socket, text = LocalWebSocketPeer.Hello)
      respondIdentify(socket                    = socket)
      LocalWebSocketPeer.answerDiscovery(socket = socket)
      LocalWebSocketPeer.expectClose(socket     = socket)
    val policy = ReconnectPolicy
      .create(maxRetries = 3, initialDelay = 1.millis, maxDelay = 4.millis, jitterFraction = 0.0)
      .toOption
      .get
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      reconnectWithDefaults(config = ObsConfig(uri = uri), policy = policy): (generation, _) =>
        ReconnectDecision.Complete(value = generation.value)
    assertEquals(result, Right(1L))

  test(s"$backendName: a peer normal close surfaces the protocol-level termination state"):
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket = socket)
      LocalWebSocketPeer.send(socket    = socket, text = LocalWebSocketPeer.Hello)
      respondIdentify(socket            = socket)
      // op 6 here is the client's discovery GetVersion
      assertEquals(LocalWebSocketPeer.receiveMessage(socket = socket).op, ObsOp.Request)
      LocalWebSocketPeer.send(socket = socket, text = "", opcode = Opcode.Close)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      connect(
        config  = ObsConfig(uri = uri),
        options = defaultOptions,
      )(use = _ => fail(message = "discovery is withheld; the callback must not run"))
    assertEquals(
      result,
      Left(ObsError.Transport(message = "WebSocket closed", closeCode = expectedCleanCloseCode)),
    )

  test(s"$backendName: reconnect after an abrupt drop opens a fresh generation on a new connection"):
    def firstConnection(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket         = socket)
      LocalWebSocketPeer.send(socket            = socket, text = LocalWebSocketPeer.Hello)
      respondIdentify(socket                    = socket)
      LocalWebSocketPeer.answerDiscovery(socket = socket)
      // The callback's request lands; the server then drops the connection with a retryable shutdown code
      // (1011: valid per pekko-http's CloseCodes and retryable per ReconnectPolicy).
      assertEquals(LocalWebSocketPeer.receiveMessage(socket = socket).op, ObsOp.Request)
      LocalWebSocketPeer.sendClose(socket = socket, statusCode = 1011)
    def secondConnection(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket         = socket)
      LocalWebSocketPeer.send(socket            = socket, text = LocalWebSocketPeer.Hello)
      respondIdentify(socket                    = socket)
      LocalWebSocketPeer.answerDiscovery(socket = socket)
      LocalWebSocketPeer.expectClose(socket     = socket)
    val policy = ReconnectPolicy
      .create(maxRetries = 3, initialDelay = 1.millis, maxDelay = 4.millis, jitterFraction = 0.0)
      .toOption
      .get
    var notices = Vector.empty[ReconnectNotice]
    val result  = LocalWebSocketPeer.runAll(scripts = List(firstConnection, secondConnection)): uri =>
      val config = ObsConfig(uri = uri)
      reconnect(config = config, policy = policy, onNotice = notice => notices = notices :+ notice):
        (generation, session) =>
          if generation.value == 1 then
            ReconnectDecision.Retry(
              cause                = session.rawRequest(requestType = "GetVersion").leftValue,
              desiredSubscriptions = config.eventSubscriptions,
            )
          else ReconnectDecision.Complete(value = generation.value)
    assertEquals(result, Right(2L))
    assert(notices.exists(_.isInstanceOf[ReconnectNotice.EventGap]), s"missing EventGap in $notices")
    assert(notices.exists(_.isInstanceOf[ReconnectNotice.RetryScheduled]), s"missing RetryScheduled in $notices")
    assert(
      notices.exists:
        case ReconnectNotice.Reconnected(generation, previous) => generation.value == 2 && previous.value == 1
        case _                                                 => false
      ,
      s"missing Reconnected(2 <- 1) in $notices",
    )

  test(s"$backendName: interrupting a caller blocked on a withheld response returns promptly and releases TCP"):
    val inFlight                             = new CountDownLatch(1)
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket         = socket)
      LocalWebSocketPeer.send(socket            = socket, text = LocalWebSocketPeer.Hello)
      respondIdentify(socket                    = socket)
      LocalWebSocketPeer.answerDiscovery(socket = socket)
      assertEquals(LocalWebSocketPeer.receiveMessage(socket = socket).op, ObsOp.Request)
      inFlight.countDown()
      // Response withheld. Scope exit must still send Close and free the socket.
      LocalWebSocketPeer.expectClose(socket = socket)
      assertTcpReleased(socket              = socket)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      connect(config = ObsConfig(uri = uri), options = defaultOptions): session =>
        supervised:
          val pending = forkCancellable(session.rawRequest(requestType = "Withheld"))
          assert(inFlight.await(3, TimeUnit.SECONDS), "request never reached the peer")
          val started  = System.nanoTime()
          val outcome  = pending.cancel()
          val elapsed  = (System.nanoTime() - started).nanos
          val surfaced = outcome match
            case Left(_: InterruptedException) => true
            case Right(Left(_: ObsError))      => true
            case _                             => false
          assert(surfaced, s"cancel must surface interruption or a typed error, got $outcome")
          assert(elapsed < 1.second, s"cancel took $elapsed")
    assertEquals(result, Right(()))

  test(s"$backendName: concurrent requests answered in reverse order each get their own response"):
    val count                                = 4
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket         = socket)
      LocalWebSocketPeer.send(socket            = socket, text = LocalWebSocketPeer.Hello)
      respondIdentify(socket                    = socket)
      LocalWebSocketPeer.answerDiscovery(socket = socket)
      val requests =
        Vector.fill(count)(LocalWebSocketPeer.receiveMessage(socket = socket))
      requests.reverse.foreach: request =>
        val id          = request.data.string(name = "requestId").rightValue
        val requestType = request.data.string(name = "requestType").rightValue
        LocalWebSocketPeer.send(
          socket = socket,
          text   =
            s"""{"op":7,"d":{"requestType":"$requestType","requestId":"$id","requestStatus":{"result":true,"code":100},"responseData":{"tag":"$requestType"}}}""",
        )
      LocalWebSocketPeer.expectClose(socket = socket)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      connect(config = ObsConfig(uri = uri), options = defaultOptions): session =>
        supervised:
          (1 to count)
            .map(index => fork(session.rawRequest(requestType = s"Echo$index")))
            .map(_.join())
            .toVector
    assertEquals(
      result,
      Right((1 to count).toVector.map(index =>
        Right(JsonObject(fields = Map("tag" -> JsonValue.Str(value = s"Echo$index"))))
      )),
    )
