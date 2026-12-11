package com.worxbend.obs.websocket.client.transport.sttp

import com.worxbend.obs.websocket.client.protocol.{Protocol, WireMessage}
import java.net.{InetAddress, ServerSocket, Socket}
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64
import ox.{fork, supervised, timeout}
import scala.concurrent.duration.*

/** Independent minimal RFC6455 peer; exercises the actual sttp/JDK socket path. */
private[client] object LocalWebSocketPeer:
  def run[A](server: Socket => Unit)(client: String => A): A = runAll(scripts = List(server))(client = client)

  /** Accepts one connection per script, sequentially, on a single listener. The client runs concurrently; each script
    * owns exactly one accepted socket and must release it.
    */
  def runAll[A](scripts: List[Socket => Unit])(client: String => A): A = timeout(8.seconds):
    supervised:
      val listener = new ServerSocket(0, 1, InetAddress.getLoopbackAddress)
      try
        val peer = fork:
          scripts.foreach: script =>
            val socket = listener.accept()
            socket.setSoTimeout(3000)
            try script(socket)
            finally socket.close()
        val result = client(s"ws://localhost:${listener.getLocalPort}")
        peer.join()
        result
      finally listener.close()

  def upgrade(socket: Socket): Unit = acceptUpgrade(socket = socket, request = readHeaders(socket = socket))

  /** Answers an already-read upgrade `request` with `101 Switching Protocols`, appending `extraHeaders` lines. */
  def acceptUpgrade(socket: Socket, request: String, extraHeaders: Vector[String] = Vector.empty): Unit =
    val key    = request.split("\r\n").find(_.toLowerCase.startsWith("sec-websocket-key:")).get.split(":", 2)(1).trim
    val accept = Base64.getEncoder.encodeToString(
      MessageDigest
        .getInstance("SHA-1")
        .digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(UTF_8))
    )
    val response =
      s"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: $accept\r\n${extraHeaders.map(_ +
          "\r\n").mkString}\r\n"
    socket.getOutputStream.write(response.getBytes(UTF_8))
    socket.getOutputStream.flush()

  /** Reads the upgrade request, answers with HTTP `status`, `extraHeaders` lines and `body` on a connection it closes,
    * and returns the request headers.
    */
  def rejectUpgrade(
    socket:       Socket,
    status:       String,
    extraHeaders: Vector[String] = Vector.empty,
    body:         String = "",
  ): String =
    val headers     = readHeaders(socket = socket)
    val bodyBytes   = body.getBytes(UTF_8)
    val headerLines = (s"Content-Length: ${bodyBytes.length}" +: extraHeaders :+ "Connection: close").map(_ + "\r\n")
    val response    = s"HTTP/1.1 $status\r\n${headerLines.mkString}\r\n"
    socket.getOutputStream.write(response.getBytes(UTF_8) ++ bodyBytes)
    socket.getOutputStream.flush()
    headers

  def readHeaders(socket: Socket): String =
    val input  = socket.getInputStream
    val header = new java.lang.StringBuilder
    while !endsWithBlankLine(header = header) do
      val byte = input.read()
      require(byte >= 0 && header.length < 16384, "Invalid handshake")
      val _ = header.append(byte.toChar)
    header.toString

  private def endsWithBlankLine(header: java.lang.StringBuilder): Boolean =
    val length = header.length
    length >= 4 && header.charAt(length - 4) == '\r' && header.charAt(length - 3) == '\n' &&
    header.charAt(length - 2) == '\r' && header.charAt(length - 1) == '\n'

  /** RFC 6455 frame opcodes. */
  object Opcode:
    val Continuation: Int = 0
    val Text: Int         = 1
    val Close: Int        = 8
    val Ping: Int         = 9
    val Pong: Int         = 10

  /** First-byte FIN bit; marks the final fragment of a message. */
  val Fin: Int = 0x80

  /** First-byte RSV1 bit; set on frames compressed by permessage-deflate (RFC 7692). */
  val Rsv1: Int = 0x40

  /** OBS WebSocket message opcodes (the `op` field) the tests inspect. */
  object ObsOp:
    val Identify: Int        = 1
    val Request: Int         = 6
    val RequestResponse: Int = 7

  /** The OBS Hello (op 0) this peer sends when no authentication is required. */
  val Hello: String = """{"op":0,"d":{"obsWebSocketVersion":"5.6.3","rpcVersion":1}}"""

  /** The OBS Identified (op 2) reply to a client Identify. */
  val Identified: String = """{"op":2,"d":{"negotiatedRpcVersion":1}}"""

  def send(socket: Socket, text: String, opcode: Int = Opcode.Text, finalFragment: Boolean = true): Unit =
    sendRaw(socket = socket, firstByte = (if finalFragment then Fin else 0) | opcode, payload = text.getBytes(UTF_8))

  /** A final text frame carrying arbitrary bytes, including malformed UTF-8 that `send` cannot encode. */
  def sendRawText(socket: Socket, bytes: Array[Byte]): Unit =
    sendRaw(socket = socket, firstByte = Fin | Opcode.Text, payload = bytes)

  /** An unmasked frame with an explicit first byte, so tests can set RSV bits or any opcode. */
  def sendRaw(socket: Socket, firstByte: Int, payload: Array[Byte]): Unit =
    val out = socket.getOutputStream
    out.write(firstByte)
    if payload.length < 126 then out.write(payload.length)
    else if payload.length < 65536 then
      out.write(126)
      out.write(payload.length >> 8)
      out.write(payload.length & 255)
    else
      out.write(127)
      (56 to 0 by -8).foreach(shift => out.write((payload.length.toLong >> shift).toInt & 255))
    out.write(payload)
    out.flush()

  /** Close frame carrying an arbitrary status code, which text payloads cannot encode. */
  def sendClose(socket: Socket, statusCode: Int): Unit =
    sendRaw(
      socket    = socket,
      firstByte = Fin | Opcode.Close,
      payload   = Array((statusCode >> 8).toByte, statusCode.toByte),
    )

  def receive(socket: Socket): (Int, String) =
    val (opcode, payload) = receiveBytes(socket = socket)
    (opcode, new String(payload, UTF_8))

  /** Reads one client frame and returns its opcode and unmasked payload bytes. */
  def receiveBytes(socket: Socket): (Int, Array[Byte]) =
    val input = socket.getInputStream
    val first = input.read()
    require(first >= 0, "Client closed before frame")
    val second = input.read()
    require(second >= 0, "Client closed before frame")
    val length = (second & 127) match
      case 126 =>
        val ext = readExactly(input = input, count = 2)
        ((ext(0) & 255) << 8) | (ext(1) & 255)
      case 127 => throw new IllegalArgumentException("Test frame too large")
      case n   => n
    val mask = if (second & 128) != 0 then readExactly(input = input, count = 4) else Array.emptyByteArray
    val data = readExactly(input = input, count = length)
    if mask.nonEmpty then
      var index = 0
      while index < data.length do
        data(index) = (data(index) ^ mask(index % 4)).toByte
        index += 1
    (first & 15, data)

  /** Reads exactly `count` bytes, failing clearly when the client closes mid-frame. */
  private def readExactly(input: java.io.InputStream, count: Int): Array[Byte] =
    val bytes = input.readNBytes(count)
    require(bytes.length == count, "Client closed mid-frame")
    bytes

  /** Reads the next frame and decodes it as an OBS wire message. */
  def receiveMessage(socket: Socket): WireMessage = Protocol.decode(text = receive(socket = socket)._2).rightValue

  /** Asserts that the next frame the client sends is a Close. */
  def expectClose(socket: Socket)(using munit.Location): Unit =
    munit.Assertions.assertEquals(receive(socket = socket)._1, Opcode.Close, "Expected a Close frame")

  /** Upgrades, sends `hello`, expects Identify, and answers Identified. */
  def identify(socket: Socket, hello: String = Hello): Unit =
    upgrade(socket             = socket)
    send(socket                = socket, text = hello)
    acknowledgeIdentify(socket = socket)

  /** Reads the client's Identify and answers Identified. Pong frames before it are skipped: JDK-backed adapters can
    * legitimately emit two pongs for one ping (the JDK client answers at the protocol layer and the transport loop
    * answers through its frame mapping).
    */
  def acknowledgeIdentify(socket: Socket): Unit =
    var frame = receive(socket = socket)
    while frame._1 == Opcode.Pong do frame = receive(socket = socket)
    require(Protocol.decode(text = frame._2).rightValue.op == ObsOp.Identify, "Expected Identify")
    send(socket = socket, text = Identified)

  /** Answers `request` with a successful RequestResponse (op 7) carrying the raw JSON `responseData`. */
  def respond(socket: Socket, request: WireMessage, responseData: String): Unit =
    val id          = request.data.string(name = "requestId").rightValue
    val requestType = request.data.string(name = "requestType").rightValue
    send(
      socket = socket,
      text   =
        s"""{"op":${ObsOp.RequestResponse},"d":{"requestType":"$requestType","requestId":"$id","requestStatus":{"result":true,"code":100},"responseData":$responseData}}""",
    )

  /** Reads the client's GetVersion discovery request and answers it with `availableRequests` as the catalog. */
  def answerDiscovery(socket: Socket, availableRequests: Vector[String] = Vector.empty): Unit =
    val requests = availableRequests.map(name => s""""$name"""").mkString(",")
    respond(
      socket       = socket,
      request      = receiveMessage(socket = socket),
      responseData = s"""{"availableRequests":[$requests]}""",
    )
