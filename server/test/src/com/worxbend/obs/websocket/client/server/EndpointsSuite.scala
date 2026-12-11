package com.worxbend.obs.websocket.client.server

import com.worxbend.obs.websocket.client.{protocol, ObsConfig, ObsError}
import com.worxbend.obs.websocket.client.transport.sttp.LocalWebSocketPeer
import _root_.sttp.client4.*
import _root_.sttp.model.StatusCode
import _root_.sttp.tapir.PublicEndpoint
import _root_.sttp.tapir.client.sttp4.SttpClientInterpreter
import _root_.sttp.tapir.server.stub4.TapirSyncStubInterpreter
import ch.qos.logback.classic.spi.ILoggingEvent
import TestResults.orFail
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

class EndpointsSuite extends munit.FunSuite:
  private val httpEndpoint: _root_.sttp.model.Uri = uri"http://localhost"

  // RFC 6455 close frame opcode: a scoped connection must shut its WebSocket down.
  private val CloseOpcode: Int = 8

  // sttp's close only shuts down the client executor and leaves JDK keep-alive
  // connections open, which would block the server's graceful stop for its full
  // default window. An owned java.net.http.HttpClient really closes them.
  private def withOwnedClient[A](use: SyncBackend => A): A =
    val jdk = java.net.http.HttpClient.newHttpClient()
    try use(_root_.sttp.client4.httpclient.HttpClientSyncBackend.usingClient(jdk))
    finally jdk.close()

  private def call[E, O](
    endpoint: PublicEndpoint[Unit, E, O, Any],
    base:     _root_.sttp.model.Uri,
    client:   SyncBackend,
  ): Response[Either[E, O]] =
    SttpClientInterpreter().toRequestThrowDecodeFailures(endpoint, Some(base)).apply(()).send(client)

  private def assertHealth(port: Int): Unit =
    withOwnedClient: client =>
      val response = call(endpoint = Endpoints.health, base = uri"http://127.0.0.1:$port", client = client)
      assertEquals(response.body, Right(Health(status = "ok")))

  private def portReleased(port: Int): Boolean = scala.util
    .Try(new java.net.ServerSocket(port, 50, java.net.InetAddress.getByName("127.0.0.1")).close())
    .isSuccess

  private def fixed(result: => Either[ObsError, VersionInformation]): ObsReadService = new ObsReadService:
    def version(): Either[ObsError, VersionInformation] = result

  private def backend(result: Either[ObsError, VersionInformation]): SyncBackend =
    backend(service = fixed(result = result))

  private def backend(service: ObsReadService): SyncBackend =
    TapirSyncStubInterpreter().whenServerEndpointsRunLogic(Endpoints.all(service = service)).backend()

  private def validationError(config: ObsConfig): ObsError =
    config.validate.swap.getOrElse(fail(s"configuration unexpectedly valid: $config"))

  /** Feeds every formatted message from `loggerClass` to `onMessage` while `body` runs, then detaches. */
  private def withLogListener[A](loggerClass: Class[?])(onMessage: String => Unit)(body: => A): A =
    val logger   = org.slf4j.LoggerFactory.getLogger(loggerClass).asInstanceOf[ch.qos.logback.classic.Logger]
    val appender = new ch.qos.logback.core.AppenderBase[ILoggingEvent]:
      override def append(event: ILoggingEvent): Unit = onMessage(event.getFormattedMessage)
    appender.setContext(logger.getLoggerContext)
    appender.start()
    logger.addAppender(appender)
    try body
    finally
      val _ = logger.detachAppender(appender)
      appender.stop()

  private def withCapturedLogs[A](loggerClass: Class[?])(body: => A): (A, Vector[String]) =
    val messages                      = java.util.concurrent.ConcurrentLinkedQueue[String]()
    def record(message: String): Unit =
      val _ = messages.add(message)
    val result = withLogListener(loggerClass = loggerClass)(record)(body)
    (result, messages.asScala.toVector)

  private def assertRedactedUnavailable(service: ObsReadService, expectedLog: String): Unit =
    val (response, messages) = withCapturedLogs(loggerClass = Endpoints.getClass):
      call(endpoint = Endpoints.version, base = httpEndpoint, client = backend(service = service))
    assertEquals(
      (response.code, response.body),
      (StatusCode.ServiceUnavailable, Left(ApiFailure(message = "OBS is unavailable"))),
    )
    assertEquals(messages, Vector(expectedLog))
    assert(!messages.exists(_.contains("sensitive upstream detail")), messages)

  /** Hello, Identify and Identified; `identifiedDelay` stalls the peer before it confirms identification. */
  private def handshake(socket: java.net.Socket, identifiedDelay: FiniteDuration = Duration.Zero): Unit =
    LocalWebSocketPeer.upgrade(socket = socket)
    LocalWebSocketPeer.send(socket = socket, text = """{"op":0,"d":{"obsWebSocketVersion":"5.6.3","rpcVersion":1}}""")
    val _ = LocalWebSocketPeer.receive(socket = socket)
    ox.sleep(identifiedDelay)
    LocalWebSocketPeer.send(socket = socket, text = """{"op":2,"d":{"negotiatedRpcVersion":1}}""")

  test("health endpoint returns a JSON liveness response without OBS"):
    val response =
      call(endpoint = Endpoints.health, base = httpEndpoint, client = backend(result = Left(ObsError.Closed)))
    assertEquals(response.body, Right(Health(status = "ok")))

  test("read-only version endpoint returns OBS versions"):
    val expected = VersionInformation(obs = "32.0.0", websocket = "5.6.3")
    val response = call(endpoint = Endpoints.version, base = httpEndpoint, client = backend(result = Right(expected)))
    assertEquals(response.body, Right(expected))

  test("OBS failures produce a redacted 503 JSON error and a redacted log line"):
    assertRedactedUnavailable(
      service     = fixed(result = Left(ObsError.Authentication(message = "sensitive upstream detail"))),
      expectedLog = "OBS version request failed: Authentication",
    )

  test("unchecked service defects produce the same redacted 503 JSON error and log only the defect class"):
    assertRedactedUnavailable(
      service     = fixed(result = throw new RuntimeException("sensitive upstream detail")),
      expectedLog = "OBS version request defect: java.lang.RuntimeException",
    )

  test("Swagger serves HTML, JavaScript, CSS and OpenAPI over Netty"):
    ox.supervised:
      val service = new ObsReadService:
        def version(): Either[ObsError, VersionInformation] = Right(VersionInformation(obs = "32", websocket = "5"))
      val binding = Main.start(http = HttpConfig(host = "127.0.0.1", port = 0), service = service)
      val jdk     = ox.useInScope(java.net.http.HttpClient.newHttpClient())(_.close())
      val client  = _root_.sttp.client4.httpclient.HttpClientSyncBackend.usingClient(jdk)
      val base    = s"http://127.0.0.1:${binding.port}"
      def get(path: String): Response[Either[String, String]] =
        basicRequest.get(_root_.sttp.model.Uri.unsafeParse(base + path)).send(client)
      def assertAsset(path: String, contentType: String): String =
        val response = get(path = path)
        assertEquals((path, response.code), (path, StatusCode.Ok))
        assert(
          response.contentType.exists(_.startsWith(contentType)),
          s"$path content type ${response.contentType} does not start with $contentType",
        )
        response.body.toOption.filter(_.nonEmpty).getOrElse(fail(s"$path body must not be empty"))
      val _       = assertAsset(path = "/docs/", contentType = "text/html")
      val _       = assertAsset(path = "/docs/swagger-ui-bundle.js", contentType = "application/javascript")
      val _       = assertAsset(path = "/docs/swagger-ui.css", contentType = "text/css")
      val openApi = assertAsset(path = "/docs/docs.yaml", contentType = "application/yaml")
      assert(openApi.contains("openapi: 3"), "docs.yaml must be an OpenAPI 3 document")
      assert(openApi.contains("/health:"), "docs.yaml must declare the /health path")
      assert(openApi.contains("/obs/version:"), "docs.yaml must declare the /obs/version path")

  test("live service rejects invalid configuration without opening a socket"):
    val config = ObsConfig(uri = "https://localhost")
    assertEquals(ObsReadService.live(config = config).version(), Left(validationError(config = config)))

  test("application entrypoint logs the assigned port and releases it on cancellation"):
    import java.nio.file.Files
    val source = Files.createTempFile("obs-server-test", ".conf")
    try
      val _ = Files.writeString(source, """http { host = "127.0.0.1", port = 0 }, obs { url = "ws://127.0.0.1:1" }""")
      ox.timeout(12.seconds):
        ox.supervised:
          val startupPorts                     = ox.channels.Channel.buffered[Int](1)
          def onMessage(message: String): Unit =
            if message.startsWith("Swagger UI: ") then
              startupPorts.send(java.net.URI.create(message.stripPrefix("Swagger UI: ")).getPort)
          withLogListener(loggerClass = Main.getClass)(onMessage):
            // run, not main: OxApp.main calls System.exit when interrupted, which would kill the test JVM.
            val application = ox.forkCancellable:
              ox.supervised(Main.run(args = Vector(source.toString)))
            val port = startupPorts.receive()
            try assertHealth(port = port)
            finally
              val _ = application.cancel()
            assert(portReleased(port = port), s"Assigned port $port must be rebindable after cancellation")
    finally Files.delete(source)

  test("live service discovers and reads the version through an actual WebSocket"):
    // The endpoint reuses immutable startup discovery: no second GetVersion.
    val getVersionRequests                   = 1
    def serve(socket: java.net.Socket): Unit =
      handshake(socket = socket)
      for _ <- 1 to getVersionRequests do
        val request = orFail(
          result = protocol.Protocol.decode(text = LocalWebSocketPeer.receive(socket = socket)._2),
          what   = "decode client frame",
        )
        val id = orFail(result = request.data.string(name = "requestId"), what = "requestId")
        LocalWebSocketPeer.send(
          socket = socket,
          text   =
            s"""{"op":7,"d":{"requestType":"GetVersion","requestId":"$id","requestStatus":{"result":true,"code":100},"responseData":{"obsVersion":"32.0.0","obsWebSocketVersion":"5.6.3","rpcVersion":1,"availableRequests":["GetVersion"],"supportedImageFormats":["png"],"platform":"linux","platformDescription":"test"}}}""",
        )
      assertEquals(LocalWebSocketPeer.receive(socket = socket)._1, CloseOpcode)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      ObsReadService.live(config = ObsConfig(uri = uri)).version()
    assertEquals(result, Right(VersionInformation(obs = "32.0.0", websocket = "5.6.3")))

  test("live version pre-upgrade stall uses the total budget and physically releases TCP"):
    ox.supervised:
      val released                             = ox.channels.Channel.buffered[Unit](1)
      def serve(socket: java.net.Socket): Unit =
        val _ = LocalWebSocketPeer.readHeaders(socket = socket)
        // Never upgrade. EOF (not merely a returned timeout) proves owned-client cleanup.
        assertEquals(socket.getInputStream.read(), -1)
        released.send(())
      val result = LocalWebSocketPeer.run(server = serve): uri =>
        val started  = System.nanoTime()
        val response = ObsReadService.live(
          config = ObsConfig(
            uri               = uri,
            connectionTimeout = 5.seconds,
            handshakeTimeout  = 5.seconds,
            requestTimeout    = 800.millis,
            shutdownTimeout   = 100.millis,
          )
        ).version()
        val elapsed = (System.nanoTime() - started).nanos
        assert(elapsed < 1800.millis, s"Budget plus cleanup/timing tolerance exceeded: $elapsed")
        assertEquals(response, Left(ObsError.Timeout(operation = "version")))
        ox.timeout(1.second)(released.receive())
        response
      assertEquals(result, Left(ObsError.Timeout(operation = "version")))

  test("slow upgrade and handshake leave only the current total budget for discovery"):
    def serve(socket: java.net.Socket): Unit =
      ox.sleep(350.millis)
      handshake(socket = socket, identifiedDelay = 350.millis)
      val _ = LocalWebSocketPeer.receive(socket = socket) // Startup GetVersion; never answer it.
      assertEquals(LocalWebSocketPeer.receive(socket = socket)._1, CloseOpcode)
      assertEquals(socket.getInputStream.read(), -1)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      val started  = System.nanoTime()
      val response = ObsReadService.live(
        config = ObsConfig(
          uri               = uri,
          connectionTimeout = 5.seconds,
          handshakeTimeout  = 5.seconds,
          requestTimeout    = 1.second,
          shutdownTimeout   = 100.millis,
        )
      ).version()
      val elapsed = (System.nanoTime() - started).nanos
      assert(elapsed < 1500.millis, s"Discovery must not receive a fresh total budget: $elapsed")
      response
    assertEquals(result, Left(ObsError.Timeout(operation = "version")))

  test("invalid configuration is not masked by a tiny total budget"):
    val config = ObsConfig(uri = "https://localhost", requestTimeout = 1.nanosecond)
    assertEquals(ObsReadService.live(config = config).version(), Left(validationError(config = config)))

  test("live version read is bounded by one overall timeout"):
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket = socket)
      // Stay silent past the client's overall budget; the read ends when the client gives up and closes.
      try
        val _ = LocalWebSocketPeer.receive(socket = socket)
      catch case _: java.io.IOException | _: IllegalArgumentException => ()
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      ObsReadService
        .live(config = ObsConfig(uri = uri, handshakeTimeout = 5.seconds, requestTimeout = 200.millis))
        .version()
    assertEquals(result, Left(ObsError.Timeout(operation = "version")))
