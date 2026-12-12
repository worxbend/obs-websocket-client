package com.worxbend.obs.websocket.client.transport.sttp

import com.worxbend.obs.websocket.client.transport.{AbstractObsTransport, TransportErrors, TransportFrame}
import com.worxbend.obs.websocket.client.ObsError
import _root_.sttp.client4.ws.SyncWebSocket
import _root_.sttp.ws.{WebSocketClosed, WebSocketException, WebSocketFrame}
import java.io.IOException
import java.util.concurrent.ExecutionException
import scala.concurrent.duration.*
import scala.util.control.NonFatal

/** JDK sync adapter over the shared transport loop; keeps only the sttp frame mapping and the sync error boundary.
  *
  * sttp's text API delivers decoded strings, so original UTF-8 bytes are unavailable here. If a backend replaces
  * invalid bytes with U+FFFD, that replacement can remain valid inside a JSON string and pass protocol decoding. Strict
  * rejection of malformed wire UTF-8 therefore depends on the selected WebSocket backend.
  *
  * Size enforcement: the JDK client delivers each wire frame separately (`last` flag intact), so the shared loop checks
  * the running byte total per fragment and aborts the connection at the crossing frame, before the client reassembles
  * the message. One individual frame is still fully decoded to a `String` by the JDK before the check —
  * `java.net.http.WebSocket` exposes no frame-size setting — but a fragmented message cannot grow past the limit.
  */
final private[sttp] class SttpTransport(
  socket:          SyncWebSocket,
  maxMessageBytes: Int,
  shutdownTimeout: FiniteDuration,
  abortConnection: () => Unit,
  writeTimeout:    FiniteDuration = SttpOptions.DefaultWriteTimeout,
  readIdleTimeout: Option[FiniteDuration] = None,
) extends AbstractObsTransport(
      maxMessageBytes = maxMessageBytes,
      shutdownTimeout = shutdownTimeout,
      abortConnection = abortConnection,
      writeTimeout    = writeTimeout,
      readIdleTimeout = readIdleTimeout,
    ):
  override protected def receiveFrame(): Either[ObsError, TransportFrame] =
    socketBoundary(operation = socket.receive()).map(toFrame)

  // SyncWebSocket guarantees thread-safe sends, including serialization against control frames.
  override protected def sendTextFrame(text: String): Either[ObsError, Unit] =
    socketBoundary(operation = socket.sendText(text))

  override protected def sendPongFrame(payload: Array[Byte]): Either[ObsError, Unit] =
    socketBoundary(operation = socket.send(WebSocketFrame.Pong(payload)))

  override protected def sendCloseFrame(): Either[ObsError, Unit] =
    socketBoundary(operation = socket.close())

  private def toFrame(frame: WebSocketFrame): TransportFrame = frame match
    case WebSocketFrame.Text(payload, finalFragment, _) =>
      TransportFrame.Text(payload = payload, finalFragment = finalFragment)
    case _: WebSocketFrame.Binary     => TransportFrame.Binary
    case WebSocketFrame.Ping(payload) => TransportFrame.Ping(payload = payload)
    case _: WebSocketFrame.Pong       => TransportFrame.Pong
    case close: WebSocketFrame.Close  => TransportFrame.Close(statusCode = close.statusCode)

  // sttp sync backend blocks via cf.get(): JDK send failure arrives as ExecutionException(cause). Unwrap so it maps
  // like the async adapters; fatal causes propagate unchanged while non-fatal ones map through transportError. Other
  // WebSocketException subclasses (OkHttp's SendMessageException when the backend rejects a send) are retryable
  // transport failures, not defects. transportError keeps the close code by matching WebSocketClosed first.
  private def socketBoundary[A](operation: => A): Either[ObsError, A] =
    try Right(operation)
    catch
      case failure: ExecutionException =>
        Option(failure.getCause).getOrElse(failure) match
          case NonFatal(cause) => Left(transportError(failure = cause))
          case fatal           => throw fatal
      case failure @ (_: IOException | _: WebSocketException) => Left(transportError(failure = failure))

  private def transportError(failure: Throwable): ObsError = failure match
    case closed: WebSocketClosed => TransportErrors.closed(closeCode = closed.frame.map(_.statusCode))
    case _: IOException          => TransportErrors.IoFailed
    case _                       => TransportErrors.OperationFailed
