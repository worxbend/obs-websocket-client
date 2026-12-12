package com.worxbend.obs.websocket.client.transport.fs2

import cats.effect.IO
import com.worxbend.obs.websocket.client.transport.{AbstractObsTransport, TransportErrors, TransportFrame}
import com.worxbend.obs.websocket.client.ObsError
import java.io.IOException
import scala.concurrent.duration.*
import sttp.ws.{WebSocket, WebSocketClosed, WebSocketException, WebSocketFrame}

/** fs2 adapter over the shared transport loop; keeps only the effect runner invocation, frame mapping, and error
  * boundary. Each backend effect is driven through [[Fs2Runner]], so every blocking wait is interruptible; interruption
  * requests cancellation of the underlying cats-effect fiber without waiting for its finalizers (see [[Fs2Runner]]).
  *
  * The fs2 backend delivers decoded strings over the same JDK WebSocket as the sync backend, so original UTF-8 bytes
  * are unavailable here. Strict rejection of malformed wire UTF-8 therefore depends on the backend's decoding, exactly
  * as documented for the sttp sync transport. Size enforcement also matches the sttp sync transport: frames arrive
  * individually, the message's cumulative UTF-8 size is checked as each fragment arrives, and a breach aborts the
  * connection.
  */
final private[fs2] class Fs2Transport(
  socket:          WebSocket[IO],
  maxMessageBytes: Int,
  shutdownTimeout: FiniteDuration,
  abortConnection: () => Unit,
  writeTimeout:    FiniteDuration = Fs2Options.DefaultWriteTimeout,
  readIdleTimeout: Option[FiniteDuration] = None,
) extends AbstractObsTransport(
      maxMessageBytes = maxMessageBytes,
      shutdownTimeout = shutdownTimeout,
      abortConnection = abortConnection,
      writeTimeout    = writeTimeout,
      readIdleTimeout = readIdleTimeout,
    ):
  override protected def receiveFrame(): Either[ObsError, TransportFrame] =
    socketBoundary(operation = Fs2Runner.await(effect = socket.receive())).map(toFrame)

  // The backend serializes sends, including against control frames.
  override protected def sendTextFrame(text: String): Either[ObsError, Unit] =
    socketBoundary(operation = Fs2Runner.await(effect = socket.sendText(text)))

  override protected def sendPongFrame(payload: Array[Byte]): Either[ObsError, Unit] =
    socketBoundary(operation = Fs2Runner.await(effect = socket.send(WebSocketFrame.Pong(payload))))

  override protected def sendCloseFrame(): Either[ObsError, Unit] =
    socketBoundary(operation = Fs2Runner.await(effect = socket.close()))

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
      case closed: WebSocketClosed => Left(TransportErrors.closed(closeCode = closed.frame.map(_.statusCode)))
      case _: WebSocketException   => Left(TransportErrors.OperationFailed)
      case _: IOException          => Left(TransportErrors.IoFailed)
