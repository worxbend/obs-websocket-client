package com.worxbend.obs.websocket.client.transport.pekko

import com.worxbend.obs.websocket.client.transport.{AbstractObsTransport, TransportErrors, TransportFrame}
import com.worxbend.obs.websocket.client.ObsError
import java.io.IOException
import org.apache.pekko.http.scaladsl.model.ws.PeerClosedConnectionException
import org.apache.pekko.stream.{StreamDetachedException, StreamTcpException}
import scala.concurrent.Future
import scala.concurrent.duration.*
import sttp.ws.{WebSocket, WebSocketClosed, WebSocketException, WebSocketFrame}

/** Pekko adapter over the shared transport loop; keeps only the future runner invocation, frame mapping, and error
  * boundary. Each backend future is driven through [[PekkoRunner]], so every blocking wait is interruptible.
  *
  * Two Pekko-specific fidelity notes: pekko-http answers Ping frames at the protocol layer and never delivers control
  * frames to the user flow, so the Ping/Pong paths exist for interface parity but cannot fire with the real backend;
  * and a peer close with a code other than 1000/1001 fails the stream with `PeerClosedConnectionException`, which
  * carries the peer's code, while a 1000/1001 close completes the flow and surfaces with the synthetic code 1000. sttp
  * also aggregates streamed Pekko messages before delivery, so wire fragmentation is reassembled upstream of this
  * transport.
  *
  * Size enforcement: pekko-http's client `WebSocketSettings` (verified against pekko-http 1.4.0) exposes keep-alive
  * and frame logging only — no frame or message size cap — and sttp's aggregation (`runFold` over the message stream)
  * is unbounded. The native connection (`PekkoConnectionFactory`) bounds each streamed message to `maxMessageBytes + 1`
  * chars before sttp aggregates it; a caller backend from `PekkoObsClient.withBackend` keeps sttp's unbounded
  * aggregation. Either way the shared loop checks the delivered message and aborts the connection on breach.
  */
final private[pekko] class PekkoTransport(
  socket:          WebSocket[Future],
  maxMessageBytes: Int,
  shutdownTimeout: FiniteDuration,
  abortConnection: () => Unit,
  writeTimeout:    FiniteDuration = PekkoOptions.DefaultWriteTimeout,
  readIdleTimeout: Option[FiniteDuration] = None,
  awaitClosed:     () => Unit = () => (),
) extends AbstractObsTransport(
      maxMessageBytes = maxMessageBytes,
      shutdownTimeout = shutdownTimeout,
      abortConnection = abortConnection,
      writeTimeout    = writeTimeout,
      readIdleTimeout = readIdleTimeout,
    ):
  override protected def receiveFrame(): Either[ObsError, TransportFrame] =
    socketBoundary(operation = PekkoRunner.await(future = socket.receive())).map(toFrame)

  // The backend serializes sends, including against control frames.
  override protected def sendTextFrame(text: String): Either[ObsError, Unit] =
    socketBoundary(operation = PekkoRunner.await(future = socket.sendText(text)))

  override protected def sendPongFrame(payload: Array[Byte]): Either[ObsError, Unit] =
    socketBoundary(operation = PekkoRunner.await(future = socket.send(WebSocketFrame.Pong(payload))))

  override protected def sendCloseFrame(): Either[ObsError, Unit] =
    socketBoundary:
      PekkoRunner.await(future = socket.close())
      // sttp close only enqueues the Close frame. Wait for native transport termination inside the shared bounded
      // shutdown attempt, or an immediate abort could discard that queued frame before it reaches the peer.
      awaitClosed()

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
      // sttp maps a send offered to an already-closed outbound queue (Pekko's `QueueOfferResult.QueueClosed`) to an
      // IllegalStateException wrapping WebSocketClosed; a send racing queue teardown fails as StreamDetachedException.
      case ClosedCause(closed) =>
        Left(TransportErrors.closed(closeCode = closed.frame.map(_.statusCode)))
      case _: StreamDetachedException =>
        Left(TransportErrors.closed(closeCode = None))
      case closed: PeerClosedConnectionException =>
        Left(TransportErrors.closed(closeCode = Some(closed.closeCode)))
      case _: WebSocketException => Left(TransportErrors.OperationFailed)
      // Pekko reports a TCP failure such as a peer reset as an unchecked StreamTcpException, not an IOException.
      case _: (IOException | StreamTcpException) => Left(TransportErrors.IoFailed)

  /** Matches a WebSocketClosed thrown directly or as the cause of sttp's IllegalStateException wrapper. */
  private object ClosedCause:
    def unapply(error: Throwable): Option[WebSocketClosed] = error match
      case closed: WebSocketClosed        => Some(closed)
      case wrapped: IllegalStateException =>
        wrapped.getCause match
          case closed: WebSocketClosed => Some(closed)
          case _                       => None
      case _ => None
