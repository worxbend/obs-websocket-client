package com.worxbend.obs.websocket.client.transport.okhttp

import com.worxbend.obs.websocket.client.reconnect.ReconnectPolicy
import com.worxbend.obs.websocket.client.transport.sttp.{rightValue, LocalWebSocketPeer, SttpObsClient}
import com.worxbend.obs.websocket.client.transport.sttp.LocalWebSocketPeer.{Fin, ObsOp, Opcode, Rsv1}
import com.worxbend.obs.websocket.client.{ObsConfig, ObsError, PasswordProvider}
import java.net.{InetAddress, ServerSocket, SocketTimeoutException}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.zip.Deflater
import munit.FunSuite
import okhttp3.OkHttpClient
import scala.concurrent.duration.*
import sttp.client4.okhttp.OkHttpSyncBackend

/** okhttp-specific client cases; the cross-backend wire contract lives in [[OkHttpContractSuite]]. */
class OkHttpObsClientSuite extends FunSuite:
  /** OBS 5.7.0 Hello; the shared peer fixture announces 5.6.3. */
  private val Hello = """{"op":0,"d":{"obsWebSocketVersion":"5.7.0","rpcVersion":1}}"""

  test("read idle deadline aborts a stalled connection and still releases TCP"):
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.identify(socket = socket, hello = Hello)
      // op 6 here is the client's discovery GetVersion
      assertEquals(LocalWebSocketPeer.receiveMessage(socket = socket).op, ObsOp.Request)
      assertEquals(socket.getInputStream.read(), -1, "A force-aborted connection must still release TCP")
    val options = OkHttpOptions(readIdleTimeout = Some(100.millis))
    val result  = LocalWebSocketPeer.run(server = serve): uri =>
      OkHttpObsClient.connect(config = ObsConfig(uri = uri), options = options)(use =
        _ => fail(message = "discovery is withheld; the callback must not run")
      )
    assertEquals(result, Left(ObsError.Timeout(operation = "read")))

  test("upgrade redirects are refused rather than followed"):
    val target = new ServerSocket(0, 1, InetAddress.getLoopbackAddress)
    try
      def redirect(socket: java.net.Socket): Unit =
        val location = s"http://localhost:${target.getLocalPort}/"
        val _        = LocalWebSocketPeer.rejectUpgrade(
          socket       = socket,
          status       = "302 Found",
          extraHeaders = Vector(s"Location: $location"),
        )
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
      LocalWebSocketPeer.send(socket          = socket, text    = Hello)
      assertEquals(LocalWebSocketPeer.receiveMessage(socket = socket).op, ObsOp.Identify)
      LocalWebSocketPeer.send(socket            = socket, text = LocalWebSocketPeer.Identified)
      LocalWebSocketPeer.answerDiscovery(socket = socket)
      LocalWebSocketPeer.expectClose(socket     = socket)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      OkHttpObsClient.connect(config = ObsConfig(uri = uri))(_ => ())
    assertEquals(result, Right(()))

  test("a negotiated permessage-deflate extension the client never offered fails the connection"):
    val hello      = Hello.getBytes(UTF_8)
    val deflater   = new Deflater(Deflater.DEFAULT_COMPRESSION, true)
    val compressed =
      try
        deflater.setInput(hello)
        val buffer = new Array[Byte](256)
        val length = deflater.deflate(buffer, 0, buffer.length, Deflater.SYNC_FLUSH)
        buffer.take(length - 4) // RFC 7692: drop the trailing 00 00 FF FF of the sync flush
      finally deflater.end()
    def serve(socket: java.net.Socket): Unit =
      val request = LocalWebSocketPeer.readHeaders(socket = socket)
      LocalWebSocketPeer.acceptUpgrade(
        socket       = socket,
        request      = request,
        extraHeaders = Vector("Sec-WebSocket-Extensions: permessage-deflate"),
      )
      LocalWebSocketPeer.sendRaw(socket = socket, firstByte = Fin | Rsv1 | Opcode.Text, payload = compressed)
      // Reaching EOF within the socket timeout proves TCP is released. Identify would be the client's first frame.
      val received = socket.getInputStream.readAllBytes()
      assert(
        received.isEmpty || (received(0) & 0x0f) != Opcode.Text,
        "The client must not Identify over a compressed Hello",
      )
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      OkHttpObsClient.connect(config = ObsConfig(uri = uri))(_ => ())
    assertEquals(result, Left(ObsError.Transport(message = "WebSocket I/O failed")))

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

  test("aborting an interrupted caller still releases TCP and preserves the failure"):
    val interruptedProvider = new PasswordProvider:
      def password(): Either[ObsError, Option[String]] =
        Thread.currentThread().interrupt()
        Left(ObsError.Authentication(message = "lookup interrupted"))
    def serve(socket: java.net.Socket): Unit =
      LocalWebSocketPeer.upgrade(socket = socket)
      try
        while socket.getInputStream.read() != -1 do ()
      catch case _: java.net.SocketException => ()
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      try
        OkHttpObsClient.connect(config = ObsConfig(uri = uri, passwordProvider = interruptedProvider)): _ =>
          fail(message = "password lookup failed; the callback must not run")
      finally
        val _ = Thread.interrupted()
    assertEquals(result, Left(ObsError.Authentication(message = "lookup interrupted")))

  test("custom client hardened with OkHttpClientOptions refuses extensions and redirects"):
    val client = OkHttpClientOptions()
      .configure(builder = new OkHttpClient.Builder(), connectionTimeout = 5.seconds)
      .build()
    val backend = OkHttpSyncBackend.usingClient(client = client)
    try
      def serve(socket: java.net.Socket): Unit =
        val request = LocalWebSocketPeer.readHeaders(socket = socket)
        assert(!request.toLowerCase.contains("sec-websocket-extensions"), "No extension may be offered")
        LocalWebSocketPeer.acceptUpgrade(socket = socket, request = request)
        LocalWebSocketPeer.send(socket          = socket, text    = Hello)
        assertEquals(LocalWebSocketPeer.receiveMessage(socket = socket).op, ObsOp.Identify)
        LocalWebSocketPeer.send(socket            = socket, text = LocalWebSocketPeer.Identified)
        LocalWebSocketPeer.answerDiscovery(socket = socket)
        LocalWebSocketPeer.expectClose(socket     = socket)
      val connected = LocalWebSocketPeer.run(server = serve): uri =>
        SttpObsClient.withBackend(
          backend         = backend,
          config          = ObsConfig(uri = uri),
          abortConnection = () => OkHttpObsClient.abort(client = client),
        )(_ => ())
      assertEquals(connected, Right(()))

      val target = new ServerSocket(0, 1, InetAddress.getLoopbackAddress)
      try
        def redirect(socket: java.net.Socket): Unit =
          val location = s"http://localhost:${target.getLocalPort}/"
          val _        = LocalWebSocketPeer.rejectUpgrade(
            socket       = socket,
            status       = "302 Found",
            extraHeaders = Vector(s"Location: $location"),
          )
        val redirected = LocalWebSocketPeer.run(server = redirect): uri =>
          SttpObsClient.withBackend(
            backend         = backend,
            config          = ObsConfig(uri = uri),
            abortConnection = () => OkHttpObsClient.abort(client = client),
          )(_ => ())
        assertEquals(redirected, Left(ObsError.Transport(message = "WebSocket connection failed")))
        target.setSoTimeout(200)
        val _ = intercept[SocketTimeoutException](body = target.accept())
      finally target.close()
    finally
      backend.close()
      client.dispatcher.executorService.shutdown()
      client.connectionPool.evictAll()
