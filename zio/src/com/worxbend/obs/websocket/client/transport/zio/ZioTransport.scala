package com.worxbend.obs.websocket.client.transport.zio

import com.worxbend.obs.websocket.client.transport.{AbstractObsTransport, TransportErrors, TransportFrame}
import com.worxbend.obs.websocket.client.ObsError
import _root_.zio.Task
import java.io.IOException
import scala.concurrent.duration.*
import sttp.ws.{WebSocket, WebSocketClosed, WebSocketException, WebSocketFrame}

/** ZIO adapter over the shared transport loop; keeps only the effect runner invocation, frame mapping, and error
  * boundary. Each backend effect is driven through [[ZioRunner]], so every blocking wait is interruptible; interruption
  * requests cancellation of the underlying ZIO fiber, and `abortConnection` unblocks an effect that ignores it.
  *
  * The ZIO backend delivers decoded strings over the same JDK WebSocket as the sync backend, so original UTF-8 bytes
  * are unavailable here. The JDK client rejects malformed UTF-8 by failing the receive with `ProtocolException`, which
  * surfaces as the redacted I/O transport error. Size enforcement also matches the sttp sync transport: frames arrive
  * individually, the message's cumulative UTF-8 size is checked as each fragment arrives, and a breach aborts the
  * connection.
  */
final private[zio] class ZioTransport(
  socket:          WebSocket[Task],
  maxMessageBytes: Int,
  shutdownTimeout: FiniteDuration,
  abortConnection: () => Unit,
  writeTimeout:    FiniteDuration = ZioOptions.DefaultWriteTimeout,
  readIdleTimeout: Option[FiniteDuration] = None,
) extends AbstractObsTransport(
      maxMessageBytes = maxMessageBytes,
      shutdownTimeout = shutdownTimeout,
      abortConnection = abortConnection,
      writeTimeout    = writeTimeout,
      readIdleTimeout = readIdleTimeout,
    ):
  override protected def receiveFrame(): Either[ObsError, TransportFrame] =
    socketBoundary(operation = ZioRunner.await(effect = socket.receive())).map(toFrame)

  // The backend serializes sends, including against control frames.
  override protected def sendTextFrame(text: String): Either[ObsError, Unit] =
    socketBoundary(operation = ZioRunner.await(effect = socket.sendText(text)))

  override protected def sendPongFrame(payload: Array[Byte]): Either[ObsError, Unit] =
    socketBoundary(operation = ZioRunner.await(effect = socket.send(WebSocketFrame.Pong(payload))))

  override protected def sendCloseFrame(): Either[ObsError, Unit] =
    socketBoundary(operation = ZioRunner.await(effect = socket.close()))

  private def toFrame(frame: WebSocketFrame): TransportFrame = frame match
    case WebSocketFrame.Text(payload, finalFragment, _) =>
      TransportFrame.Text(payload = payload, finalFragment = finalFragment)
    case _: WebSocketFrame.Binary     => TransportFrame.Binary
    case WebSocketFrame.Ping(payload) => TransportFrame.Ping(payload = payload)
    case _: WebSocketFrame.Pong       => TransportFrame.Pong
    case close: WebSocketFrame.Close  => TransportFrame.Close(statusCode = close.statusCode)

  private def socketBoundary[A](operation: => A): Either[ObsError, A] =
    try Right(operation)
    catch
      case closed: WebSocketClosed =>
        Left(TransportErrors.closed(closeCode = closed.frame.map(_.statusCode)))
      case _: WebSocketException => Left(TransportErrors.OperationFailed)
      case _: IOException        => Left(TransportErrors.IoFailed)
