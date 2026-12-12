package com.worxbend.obs.websocket.client.transport.pekko

import com.worxbend.obs.websocket.client.ObsError
import java.io.IOException
import java.util.concurrent.{ConcurrentLinkedQueue, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import munit.FunSuite
import org.apache.pekko.http.scaladsl.model.ws.PeerClosedConnectionException
import org.apache.pekko.stream.{StreamDetachedException, StreamTcpException}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.*
import sttp.monad.FutureMonad
import sttp.model.Headers
import sttp.monad.MonadError
import sttp.ws.{WebSocket, WebSocketClosed, WebSocketFrame}

class PekkoTransportSuite extends FunSuite:
  private val incomingSizeLimitMessage: String = "Incoming message exceeds configured byte limit"
  private val closedWebSocketMessage: String   = "WebSocket closed"
  private val ioFailedMessage: String          = "WebSocket I/O failed"
  private val outgoingSizeLimitMessage: String = "Outgoing message exceeds configured byte limit"
  private val tooLarge                         = Left(ObsError.MessageTooLarge(message = incomingSizeLimitMessage))

  /** Shared always-open socket plumbing for the hand-written backend doubles below. */
  abstract private class StubSocket extends WebSocket[Future]:
    override def isOpen(): Future[Boolean]          = Future.successful(true)
    override val upgradeHeaders: Headers            = Headers(Nil)
    implicit override val monad: MonadError[Future] = new FutureMonad()(using ExecutionContext.parasitic)

  final private class Peer(frames: List[WebSocketFrame], failure: Option[Throwable] = None) extends StubSocket:
    @volatile private var remaining                = frames
    @volatile var sent: List[WebSocketFrame]       = Nil
    override def receive(): Future[WebSocketFrame] = failure match
      case Some(error) => Future.failed(error)
      case None        =>
        Future.successful:
          val frame = remaining.head
          remaining = remaining.tail
          frame
    override def send(frame: WebSocketFrame, isContinuation: Boolean): Future[Unit] = failure match
      case Some(error) => Future.failed(error)
      case None        =>
        Future.successful:
          sent = sent :+ frame

  private def transport(peer: Peer, limit: Int = 1024, abort: () => Unit = () => ()): PekkoTransport =
    new PekkoTransport(socket = peer, maxMessageBytes = limit, shutdownTimeout = 1.second, abortConnection = abort)

  /** Receives one whole text frame through a transport bounded by `limit` bytes. */
  private def receiveWhole(text: String, limit: Int): Either[ObsError, String] =
    transport(peer = new Peer(frames = List(WebSocketFrame.text(text))), limit = limit).receive()

  test("fragmented text is reassembled across ping and pong control frames"):
    val ping = Array[Byte](1, 2, 3)
    val peer = new Peer(
      frames = List(
        WebSocketFrame.Text("{", false, None),
        WebSocketFrame.Ping(ping),
        WebSocketFrame.pong,
        WebSocketFrame.text("}"),
      )
    )
    assertEquals(transport(peer = peer).receive(), Right("{}"))
    assertEquals(peer.sent, List(WebSocketFrame.Pong(ping)))

  test("incoming limit counts UTF-8 bytes across fragments and aborts on breach"):
    val aborted = new AtomicBoolean(false)
    val peer    = new Peer(frames = List(WebSocketFrame.Text("é", false, None), WebSocketFrame.text("é")))
    val socket  = transport(peer = peer, limit = 3, abort = () => aborted.set(true))
    assertEquals(socket.receive(), tooLarge)
    assert(aborted.get())

  test("exact byte limit is accepted"):
    assertEquals(receiveWhole(text = "é", limit = 2), Right("é"))

  test("binary frames fail explicitly"):
    val aborted = new AtomicBoolean(false)
    val peer    = new Peer(frames = List(WebSocketFrame.binary(Array[Byte](1))))
    assertEquals(
      transport(peer = peer, abort = () => aborted.set(true)).receive(),
      Left(ObsError.UnsupportedMessage(message = "Binary messages are unsupported; use OBS JSON encoding")),
    )
    assert(aborted.get(), "a binary frame must destroy the connection")

  test("close frame preserves status without reflecting peer-controlled text"):
    assertEquals(
      transport(peer = new Peer(frames = List(WebSocketFrame.Close(4009, "secret")))).receive(),
      Left(ObsError.Transport(message = closedWebSocketMessage, closeCode = Some(4009))),
    )

  test("backend close exception preserves status"):
    val peer = new Peer(frames = Nil, failure = Some(WebSocketClosed(Some(WebSocketFrame.Close(4011, "secret")))))
    assertEquals(
      transport(peer = peer).receive(),
      Left(ObsError.Transport(message = closedWebSocketMessage, closeCode = Some(4011))),
    )

  test("pekko peer-close exception preserves status without reflecting peer-controlled text"):
    val peer = new Peer(
      frames  = Nil,
      failure = Some(new PeerClosedConnectionException(4011, "secret")),
    )
    assertEquals(
      transport(peer = peer).receive(),
      Left(ObsError.Transport(message = closedWebSocketMessage, closeCode = Some(4011))),
    )

  test("abrupt close without a frame is represented"):
    assertEquals(
      transport(peer = new Peer(frames = Nil, failure = Some(WebSocketClosed(None)))).receive(),
      Left(ObsError.Transport(message = closedWebSocketMessage, closeCode = None)),
    )

  test("send after the outbound queue closed maps to the closed transport error"):
    val peer = new Peer(frames = Nil, failure = Some(new IllegalStateException(WebSocketClosed(None))))
    assertEquals(
      transport(peer = peer).send(text = "{}"),
      Left(ObsError.Transport(message = closedWebSocketMessage, closeCode = None)),
    )

  test("send after the outbound queue closed preserves the wrapped close status"):
    val closed = WebSocketClosed(Some(WebSocketFrame.Close(4011, "secret")))
    val peer   = new Peer(frames = Nil, failure = Some(new IllegalStateException(closed)))
    assertEquals(
      transport(peer = peer).send(text = "{}"),
      Left(ObsError.Transport(message = closedWebSocketMessage, closeCode = Some(4011))),
    )

  test("an IllegalStateException without a WebSocketClosed cause propagates instead of mapping to closed"):
    val bug    = new IllegalStateException("bug")
    val thrown =
      intercept[IllegalStateException](transport(peer = new Peer(frames = Nil, failure = Some(bug))).send(text = "{}"))
    assert(thrown eq bug, s"the unmatched failure must propagate unchanged, got $thrown")

  test("send racing outbound queue teardown maps to the closed transport error"):
    val peer = new Peer(frames = Nil, failure = Some(new StreamDetachedException()))
    assertEquals(
      transport(peer = peer).send(text = "{}"),
      Left(ObsError.Transport(message = closedWebSocketMessage, closeCode = None)),
    )

  test("I/O exception diagnostics are redacted"):
    assertEquals(
      transport(peer = new Peer(frames = Nil, failure = Some(new IOException("secret")))).receive(),
      Left(ObsError.Transport(message = ioFailedMessage)),
    )

  test("a Pekko TCP stream failure maps to the retryable I/O error"):
    val reset = new StreamTcpException("The connection closed with error: Connection reset by peer")
    assertEquals(
      transport(peer = new Peer(frames = Nil, failure = Some(reset))).receive(),
      Left(ObsError.Transport(message = ioFailedMessage)),
    )

  test("non-close WebSocketException maps to a retryable operation failure"):
    val failure = new sttp.ws.WebSocketBufferFull(1)
    assertEquals(
      transport(peer = new Peer(frames = Nil, failure = Some(failure))).receive(),
      Left(ObsError.Transport(message = "WebSocket operation failed")),
    )

  test("outgoing byte limit rejects before sending"):
    val peer = new Peer(frames = Nil)
    assertEquals(
      transport(peer = peer, limit = 1).send(text = "é"),
      Left(ObsError.MessageTooLarge(message = outgoingSizeLimitMessage)),
    )
    assertEquals(peer.sent, Nil)

  test("send forwards text unchanged"):
    val peer = new Peer(frames = Nil)
    assertEquals(transport(peer = peer).send(text = "{}"), Right(()))
    assertEquals(peer.sent, List(WebSocketFrame.text("{}")))

  test("close sends the normal close control frame"):
    val peer = new Peer(frames = Nil)
    transport(peer = peer).close()
    assertEquals(peer.sent, List(WebSocketFrame.close))

  test("forced cleanup runs even when close fails"):
    val aborted = new AtomicBoolean(false)
    val peer    = new Peer(frames = Nil, failure = Some(new IOException("close failed")))
    transport(peer = peer, abort = () => aborted.set(true)).close()
    assert(aborted.get())

  test("close restores interruption and still aborts instead of throwing"):
    val aborted = new AtomicBoolean(false)
    val peer    = new Peer(frames = Nil, failure = Some(new InterruptedException("teardown")))
    try
      transport(peer = peer, abort = () => aborted.set(true)).close()
      val interrupted = Thread.currentThread().isInterrupted
      assert(aborted.get())
      assert(interrupted, "close must restore the interrupt flag")
    finally
      val _ = Thread.interrupted()

  /** Records every sent frame type into a shared event log, so close ordering can be asserted end to end. */
  final private class OrderedPeer(events: ConcurrentLinkedQueue[String]) extends StubSocket:
    override def receive(): Future[WebSocketFrame] = Future.failed(new UnsupportedOperationException)
    override def send(frame: WebSocketFrame, isContinuation: Boolean): Future[Unit] =
      Future.successful:
        val event = frame match
          case _: WebSocketFrame.Close => "close-sent"
          case _                       => "other-sent"
        val _ = events.add(event)

  test("close sends the close frame, awaits native closure, then aborts"):
    val events                      = new ConcurrentLinkedQueue[String]()
    def record(event: String): Unit =
      val _ = events.add(event)
    val transport = new PekkoTransport(
      socket          = new OrderedPeer(events = events),
      maxMessageBytes = 1024,
      shutdownTimeout = 1.second,
      abortConnection = () => record(event = "abort"),
      awaitClosed     = () => record(event = "await"),
    )
    transport.close()
    assertEquals(events.toArray.toList, List[AnyRef]("close-sent", "await", "abort"))

  test("an awaitClosed that never completes is bounded by the shutdown deadline and still aborts"):
    val aborted   = new AtomicBoolean(false)
    val transport = new PekkoTransport(
      socket          = new Peer(frames = Nil),
      maxMessageBytes = 1024,
      shutdownTimeout = 40.millis,
      abortConnection = () => aborted.set(true),
      awaitClosed     = () => PekkoRunner.await(future = Promise[Unit]().future),
    )
    ox.timeout(2.seconds)(transport.close())
    assert(aborted.get())

  test("incoming limit counts large fragments without materializing encoded copies"):
    val fragment = "é" * 3000
    val peer     = new Peer(frames = List(WebSocketFrame.Text(fragment, false, None), WebSocketFrame.text("é")))
    assertEquals(transport(peer = peer, limit = 6002).receive(), Right(fragment + "é"))

  test("unpaired surrogates count three bytes like the U+FFFD an encoder emits"):
    val lone = "a\uD800"
    assertEquals(receiveWhole(text = lone, limit = 4), Right(lone))
    assertEquals(receiveWhole(text = lone, limit = 3), tooLarge)

  test("multi-byte characters at the exact limit pass while one byte over fails"):
    val threeBytes = "€"            // U+20AC
    val fourBytes  = "\uD83D\uDE00" // U+1F600, a surrogate pair
    assertEquals(receiveWhole(text = threeBytes, limit = 3), Right(threeBytes))
    assertEquals(receiveWhole(text = threeBytes, limit = 2), tooLarge)
    assertEquals(receiveWhole(text = fourBytes, limit = 4), Right(fourBytes))
    assertEquals(receiveWhole(text = fourBytes, limit = 3), tooLarge)

  test("outgoing byte limit accepts multi-byte text exactly at the limit"):
    val peer = new Peer(frames = Nil)
    assertEquals(transport(peer = peer, limit = 2).send(text = "é"), Right(()))
    assertEquals(peer.sent, List(WebSocketFrame.text("é")))
    assertEquals(
      transport(peer = new Peer(frames = Nil), limit = 2).send(text = "€"),
      Left(ObsError.MessageTooLarge(message = outgoingSizeLimitMessage)),
    )

  /** Models a foreign backend whose write ignores interruption but unblocks when its socket is aborted. The foreign
    * write runs on a foreign executor thread, which scope joins cannot await, so completion is signalled through a latch.
    */
  final private class BlockedPeer(frames: List[WebSocketFrame]) extends StubSocket:
    private val started                            = ox.channels.Channel.buffered[Unit](1)
    private val released                           = new java.util.concurrent.Semaphore(0)
    @volatile private var remaining                = frames
    val finished                                   = new java.util.concurrent.CountDownLatch(1)
    override def receive(): Future[WebSocketFrame] =
      Future.successful:
        val frame = remaining.head
        remaining = remaining.tail
        frame
    override def send(frame: WebSocketFrame, isContinuation: Boolean): Future[Unit] =
      Future {
        val _ = started.trySendOrClosed(())
        released.acquireUninterruptibly()
        val _ = finished.countDown()
      }(using ExecutionContext.global)
    def awaitWrite(): Unit = started.receive()
    def abort(): Unit      = released.release(10)

  private def blockedTransport(peer: BlockedPeer): PekkoTransport =
    new PekkoTransport(
      socket          = peer,
      maxMessageBytes = 1024,
      shutdownTimeout = 40.millis,
      abortConnection = () => peer.abort(),
      writeTimeout    = 40.millis,
    )

  test("write deadline aborts an uninterruptible foreign send before joining its worker"):
    val peer   = new BlockedPeer(frames = Nil)
    val result = ox.timeout(2.seconds)(blockedTransport(peer = peer).send(text = "{}"))
    assertEquals(result, Left(ObsError.Timeout(operation = "write")))
    assert(peer.finished.await(10, TimeUnit.SECONDS))

  test("pong write deadline terminates receive without waiting for the next frame"):
    val peer = new BlockedPeer(frames = List(WebSocketFrame.ping))
    assertEquals(
      ox.timeout(2.seconds)(blockedTransport(peer = peer).receive()),
      Left(ObsError.Timeout(operation = "write")),
    )
    assert(peer.finished.await(10, TimeUnit.SECONDS))

  test("close deadline aborts an uninterruptible close before joining its worker"):
    val peer = new BlockedPeer(frames = Nil)
    ox.timeout(2.seconds)(blockedTransport(peer = peer).close())
    assert(peer.finished.await(10, TimeUnit.SECONDS))

  test("caller interruption aborts an in-progress write before the scope can join it"):
    val peer = new BlockedPeer(frames = Nil)
    ox.timeout(2.seconds):
      ox.supervised:
        val sending = ox.forkCancellable(blockedTransport(peer = peer).send(text = "{}"))
        peer.awaitWrite()
        val outcome = sending.cancel()
        assert(outcome.left.exists(_.isInstanceOf[InterruptedException]), s"interruption must propagate, got $outcome")
        assert(peer.finished.await(10, TimeUnit.SECONDS))

  /** Models a foreign backend whose read blocks indefinitely until its socket is aborted. */
  final private class SilentPeer(frames: List[WebSocketFrame] = Nil) extends StubSocket:
    private val started                            = ox.channels.Channel.buffered[Unit](1)
    private val gate                               = new java.util.concurrent.Semaphore(0)
    @volatile private var remaining                = frames
    @volatile var aborted                          = false
    override def receive(): Future[WebSocketFrame] =
      Future {
        if remaining.nonEmpty then
          val frame = remaining.head
          remaining = remaining.tail
          frame
        else
          val _ = started.trySendOrClosed(())
          gate.acquireUninterruptibly()
          throw new IOException("read aborted")
      }(using ExecutionContext.global)
    override def send(frame: WebSocketFrame, isContinuation: Boolean): Future[Unit] = Future.successful(())
    def awaitRead(): Unit                                                           = started.receive()
    def abort(): Unit                                                               =
      aborted = true
      gate.release(10)

  private def idleTransport(
    peer:            SilentPeer,
    deadline:        FiniteDuration,
    shutdownTimeout: FiniteDuration = 1.second,
  ): PekkoTransport =
    new PekkoTransport(
      socket          = peer,
      maxMessageBytes = 1024,
      shutdownTimeout = shutdownTimeout,
      abortConnection = () => peer.abort(),
      writeTimeout    = 1.second,
      readIdleTimeout = Some(deadline),
    )

  test("read idle deadline aborts a silent peer and surfaces a retryable timeout"):
    val peer   = new SilentPeer
    val result = ox.timeout(2.seconds)(idleTransport(peer = peer, deadline = 40.millis).receive())
    assertEquals(result, Left(ObsError.Timeout(operation = "read")))
    result.left.foreach(error =>
      assert(
        com.worxbend.obs.websocket.client.reconnect.ReconnectPolicy.isRetryable(error = error)
      )
    )
    assert(peer.aborted)

  test("traffic within the idle deadline receives normally"):
    val peer = new SilentPeer(frames = List(WebSocketFrame.Text("{", false, None), WebSocketFrame.text("}")))
    assertEquals(idleTransport(peer = peer, deadline = 5.seconds).receive(), Right("{}"))
    assert(!peer.aborted)

  test("a stall between fragments trips the idle deadline"):
    val peer = new SilentPeer(frames = List(WebSocketFrame.Text("{", false, None)))
    assertEquals(
      ox.timeout(2.seconds)(idleTransport(peer = peer, deadline = 40.millis).receive()),
      Left(ObsError.Timeout(operation = "read")),
    )
    assert(peer.aborted)

  test("close unblocks a receive waiting inside the idle deadline"):
    val peer      = new SilentPeer
    val transport = idleTransport(peer = peer, deadline = 10.seconds, shutdownTimeout = 40.millis)
    ox.timeout(2.seconds):
      ox.supervised:
        val receiving = ox.fork(transport.receive())
        peer.awaitRead()
        transport.close()
        assertEquals(receiving.join(), Left(ObsError.Transport(message = ioFailedMessage)))
    assert(peer.aborted)

  test("caller interruption aborts a receive waiting inside the idle deadline"):
    val peer      = new SilentPeer
    val transport = idleTransport(peer = peer, deadline = 10.seconds)
    ox.timeout(2.seconds):
      ox.supervised:
        val receiving = ox.forkCancellable(transport.receive())
        peer.awaitRead()
        val outcome = receiving.cancel()
        assert(outcome.left.exists(_.isInstanceOf[InterruptedException]), s"interruption must propagate, got $outcome")
    assert(peer.aborted)

  /** Models a backend operation that fails with an unmapped exception type once the abort lands. */
  final private class CancellingPeer extends StubSocket:
    private val started                            = new java.util.concurrent.Semaphore(0)
    private val released                           = new java.util.concurrent.Semaphore(0)
    override def receive(): Future[WebSocketFrame] = Future.failed(new UnsupportedOperationException)
    override def send(frame: WebSocketFrame, isContinuation: Boolean): Future[Unit] =
      Future {
        started.release()
        released.acquireUninterruptibly()
        throw new java.util.concurrent.CancellationException("pool cancelled after abort")
      }(using ExecutionContext.global)
    def awaitSend(): Unit = assert(started.tryAcquire(2, TimeUnit.SECONDS), "send never reached the peer")
    def abort(): Unit     = released.release(10)

  test("a post-abort write failure maps to a transport error instead of a foreign defect"):
    val peer      = new CancellingPeer
    val result    = new java.util.concurrent.LinkedBlockingQueue[Either[ObsError, Unit]]()
    val transport = new PekkoTransport(
      socket          = peer,
      maxMessageBytes = 1024,
      shutdownTimeout = 40.millis,
      abortConnection = () => peer.abort(),
      writeTimeout    = 10.seconds,
    )
    val sending = new Thread(() => result.put(transport.send(text = "{}")))
    sending.setDaemon(true)
    sending.start()
    peer.awaitSend()
    transport.close()
    sending.join(5000)
    assert(!sending.isAlive, "The guarded send must finish promptly")
    val sent = result.poll(5, TimeUnit.SECONDS)
    assert(sent != null, "The send must produce a result instead of dying with the foreign exception")
    assertEquals(sent, Left(ObsError.Transport(message = closedWebSocketMessage, closeCode = None)))
