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

  /** Answers an already-read upgrade `request` with `101 Switching Protocols`. */
  def acceptUpgrade(socket: Socket, request: String): Unit =
    val key    = request.split("\r\n").find(_.toLowerCase.startsWith("sec-websocket-key:")).get.split(":", 2)(1).trim
    val accept = Base64.getEncoder.encodeToString(
      MessageDigest
        .getInstance("SHA-1")
        .digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(UTF_8))
    )
    val response =
      s"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: $accept\r\n\r\n"
    socket.getOutputStream.write(response.getBytes(UTF_8))
    socket.getOutputStream.flush()

  /** Reads the upgrade request, answers with a bodiless HTTP `status` that closes the connection, and returns the
    * request headers.
    */
  def rejectUpgrade(socket: Socket, status: String): String =
    val headers  = readHeaders(socket = socket)
    val response = s"HTTP/1.1 $status\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    socket.getOutputStream.write(response.getBytes(UTF_8))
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

  def send(socket: Socket, text: String, opcode: Int = 1, finalFragment: Boolean = true): Unit =
    val bytes = text.getBytes(UTF_8)
    val out   = socket.getOutputStream
    out.write((if finalFragment then 128 else 0) | opcode)
    if bytes.length < 126 then out.write(bytes.length)
    else if bytes.length < 65536 then
      out.write(126)
      out.write(bytes.length >> 8)
      out.write(bytes.length & 255)
    else
      out.write(127)
      (56 to 0 by -8).foreach(shift => out.write((bytes.length.toLong >> shift).toInt & 255))
    out.write(bytes)
    out.flush()

  /** Close frame carrying an arbitrary status code, which text payloads cannot encode. */
  def sendClose(socket: Socket, statusCode: Int): Unit =
    val out = socket.getOutputStream
    out.write(136) // FIN + Close opcode
    out.write(2)
    out.write(statusCode >> 8)
    out.write(statusCode & 255)
    out.flush()

  def receive(socket: Socket): (Int, String) =
    val input = socket.getInputStream
    val first = input.read()
    require(first >= 0, "Client closed before frame")
    val second = input.read()
    require(second >= 0, "Client closed before frame")
    val length = (second & 127) match
      case 126 => (input.read() << 8) | input.read()
      case 127 => throw new IllegalArgumentException("Test frame too large")
      case n   => n
    val mask = if (second & 128) != 0 then input.readNBytes(4) else Array.emptyByteArray
    val data = input.readNBytes(length)
    if mask.nonEmpty then
      var index = 0
      while index < data.length do
        data(index) = (data(index) ^ mask(index % 4)).toByte
        index += 1
    (first & 15, new String(data, UTF_8))

  /** Upgrades, sends the OBS Hello, expects Identify (op 1), and answers Identified. */
  def identify(socket: Socket): Unit =
    upgrade(socket = socket)
    send(socket    = socket, text = """{"op":0,"d":{"obsWebSocketVersion":"5.6.3","rpcVersion":1}}""")
    require(decode(socket = socket).op == 1, "Expected Identify")
    send(socket = socket, text = """{"op":2,"d":{"negotiatedRpcVersion":1}}""")

  /** Reads the client's GetVersion discovery request and answers it with an empty request catalog. */
  def answerDiscovery(socket: Socket): Unit =
    val id = decode(socket = socket).data.string(name = "requestId").rightValue
    send(
      socket = socket,
      text   =
        s"""{"op":7,"d":{"requestType":"GetVersion","requestId":"$id","requestStatus":{"result":true,"code":100},"responseData":{"availableRequests":[]}}}""",
    )

  private def decode(socket: Socket): WireMessage = Protocol.decode(text = receive(socket = socket)._2).rightValue
