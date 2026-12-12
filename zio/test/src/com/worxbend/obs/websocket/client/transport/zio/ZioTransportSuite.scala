package com.worxbend.obs.websocket.client.transport.zio

import com.worxbend.obs.websocket.client.ObsError
import _root_.zio.{Task, ZIO}
import java.io.IOException
import munit.FunSuite
import scala.concurrent.duration.*
import sttp.client4.impl.zio.RIOMonadAsyncError
import sttp.model.Headers
import sttp.monad.MonadError
import sttp.ws.{WebSocket, WebSocketClosed, WebSocketFrame}

class ZioTransportSuite extends FunSuite:
  private val incomingSizeLimitMessage: String = "Incoming message exceeds configured byte limit"
  private val closedWebSocketMessage: String   = "WebSocket closed"
  private val ioFailedMessage: String          = "WebSocket I/O failed"
  private val outgoingSizeLimitMessage: String = "Outgoing message exceeds configured byte limit"

  /** Shared always-open socket plumbing for the hand-written backend doubles below; serves `frames` in order. */
  abstract private class FakeSocket(frames: List[WebSocketFrame]) extends WebSocket[Task]:
    @volatile private var remaining               = frames
    override def isOpen(): Task[Boolean]          = ZIO.succeed(true)
    override val upgradeHeaders: Headers          = Headers(Nil)
    implicit override val monad: MonadError[Task] = new RIOMonadAsyncError

    protected def hasNextFrame: Boolean = remaining.nonEmpty

    protected def nextFrame(): WebSocketFrame =
      val frame = remaining.head
      remaining = remaining.tail
      frame

  final private class Peer(frames: List[WebSocketFrame], failure: Option[Throwable] = None)
      extends FakeSocket(frames = frames):
    @volatile var sent: List[WebSocketFrame]     = Nil
    override def receive(): Task[WebSocketFrame] = failure match
      case Some(error) => ZIO.fail(error)
      case None        => ZIO.succeed(nextFrame())
    override def send(frame: WebSocketFrame, isContinuation: Boolean): Task[Unit] = failure match
      case Some(error) => ZIO.fail(error)
      case None        =>
        ZIO.succeed:
          sent = sent :+ frame

  /** Single construction path for every transport under test; defaults mirror the `ZioTransport` constructor. */
  private def transport(
    peer:            WebSocket[Task],
    limit:           Int = 1024,
    abort:           () => Unit = () => (),
    shutdownTimeout: FiniteDuration = 1.second,
    writeTimeout:    FiniteDuration = ZioOptions.DefaultWriteTimeout,
    readIdleTimeout: Option[FiniteDuration] = None,
  ): ZioTransport =
    new ZioTransport(
      socket          = peer,
      maxMessageBytes = limit,
      shutdownTimeout = shutdownTimeout,
      abortConnection = abort,
      writeTimeout    = writeTimeout,
      readIdleTimeout = readIdleTimeout,
    )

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

  test("incoming limit counts UTF-8 bytes across fragments"):
    val peer = new Peer(frames = List(WebSocketFrame.Text("é", false, None), WebSocketFrame.text("é")))
    assertEquals(
      transport(peer = peer, limit = 3).receive(),
      Left(ObsError.MessageTooLarge(message = incomingSizeLimitMessage)),
    )

  test("incoming limit breach aborts the connection"):
    var aborted = false
    val peer    = new Peer(frames = List(WebSocketFrame.Text("é", false, None), WebSocketFrame.text("é")))
    val socket  = transport(peer = peer, limit = 3, abort = () => aborted = true)
    assertEquals(socket.receive(), Left(ObsError.MessageTooLarge(message = incomingSizeLimitMessage)))
    assert(aborted)

  test("exact byte limit is accepted"):
    assertEquals(transport(peer = new Peer(frames = List(WebSocketFrame.text("é"))), limit = 2).receive(), Right("é"))

  test("binary frames fail explicitly"):
    assertEquals(
      transport(peer = new Peer(frames = List(WebSocketFrame.binary(Array[Byte](1))))).receive(),
      Left(ObsError.UnsupportedMessage(message = "Binary messages are unsupported; use OBS JSON encoding")),
    )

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

  test("abrupt close without a frame is represented"):
    assertEquals(
      transport(peer = new Peer(frames = Nil, failure = Some(WebSocketClosed(None)))).receive(),
      Left(ObsError.Transport(message = closedWebSocketMessage, closeCode = None)),
    )

  test("I/O exception diagnostics are redacted"):
    assertEquals(
      transport(peer = new Peer(frames = Nil, failure = Some(new IOException("secret")))).receive(),
      Left(ObsError.Transport(message = ioFailedMessage)),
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
    var aborted = false
    val peer    = new Peer(frames = Nil, failure = Some(new IOException("close failed")))
    val socket  = transport(peer = peer, abort = () => aborted = true)
    socket.close()
    assert(aborted)

  test("close restores interruption and still aborts instead of throwing"):
    var aborted = false
    val peer    = new Peer(frames = Nil, failure = Some(new InterruptedException("teardown")))
    val socket  = transport(peer = peer, abort = () => aborted = true)
    try
      socket.close()
      assert(aborted)
    finally assert(Thread.interrupted(), "close must restore the interrupt flag")

  test("incoming limit counts large fragments without materializing encoded copies"):
    val fragment = "é" * 3000
    val peer     = new Peer(frames = List(WebSocketFrame.Text(fragment, false, None), WebSocketFrame.text("é")))
    assertEquals(transport(peer = peer, limit = 6002).receive(), Right(fragment + "é"))

  test("unpaired surrogates count three bytes like the U+FFFD an encoder emits"):
    val lone = "a\uD800"
    assertEquals(transport(peer = new Peer(frames = List(WebSocketFrame.text(lone))), limit = 4).receive(), Right(lone))
    assertEquals(
      transport(peer = new Peer(frames = List(WebSocketFrame.text(lone))), limit = 3).receive(),
      Left(ObsError.MessageTooLarge(message = incomingSizeLimitMessage)),
    )

  test("multi-byte characters at the exact limit pass while one byte over fails"):
    val threeBytes = "€"            // U+20AC
    val fourBytes  = "\uD83D\uDE00" // U+1F600, a surrogate pair
    assertEquals(
      transport(peer = new Peer(frames = List(WebSocketFrame.text(threeBytes))), limit = 3).receive(),
      Right(threeBytes),
    )
    assertEquals(
      transport(peer = new Peer(frames = List(WebSocketFrame.text(threeBytes))), limit = 2).receive(),
      Left(ObsError.MessageTooLarge(message = incomingSizeLimitMessage)),
    )
    assertEquals(
      transport(peer = new Peer(frames = List(WebSocketFrame.text(fourBytes))), limit = 4).receive(),
      Right(fourBytes),
    )
    assertEquals(
      transport(peer = new Peer(frames = List(WebSocketFrame.text(fourBytes))), limit = 3).receive(),
      Left(ObsError.MessageTooLarge(message = incomingSizeLimitMessage)),
    )

  test("outgoing byte limit accepts multi-byte text exactly at the limit"):
    val peer = new Peer(frames = Nil)
    assertEquals(transport(peer = peer, limit = 2).send(text = "é"), Right(()))
    assertEquals(peer.sent, List(WebSocketFrame.text("é")))
    assertEquals(
      transport(peer = new Peer(frames = Nil), limit = 2).send(text = "€"),
      Left(ObsError.MessageTooLarge(message = outgoingSizeLimitMessage)),
    )

  /** Models a foreign backend whose write ignores interruption but unblocks when its socket is aborted. The foreign
    * write runs on a ZIO executor thread, which scope joins cannot await, so completion is signalled through a latch.
    */
  final private class BlockedPeer(frames: List[WebSocketFrame]) extends FakeSocket(frames = frames):
    private val started                          = new java.util.concurrent.CountDownLatch(1)
    private val released                         = new java.util.concurrent.Semaphore(0)
    val finished                                 = new java.util.concurrent.CountDownLatch(1)
    override def receive(): Task[WebSocketFrame] = ZIO.succeed(nextFrame())
    override def send(frame: WebSocketFrame, isContinuation: Boolean): Task[Unit] =
      ZIO.attemptBlocking:
        started.countDown()
        released.acquireUninterruptibly()
        val _ = finished.countDown()
    def awaitWrite(): Unit =
      assert(started.await(5, java.util.concurrent.TimeUnit.SECONDS), "backend write must start")
    def abort(): Unit = released.release(10)

  private def blockedTransport(peer: BlockedPeer): ZioTransport =
    transport(peer = peer, abort = () => peer.abort(), shutdownTimeout = 40.millis, writeTimeout = 40.millis)

  test("write deadline aborts an uninterruptible foreign send before joining its worker"):
    val peer   = new BlockedPeer(frames = Nil)
    val result = ox.timeout(2.seconds)(blockedTransport(peer = peer).send(text = "{}"))
    assertEquals(result, Left(ObsError.Timeout(operation = "write")))
    assert(peer.finished.await(10, java.util.concurrent.TimeUnit.SECONDS))

  test("pong write deadline terminates receive without waiting for the next frame"):
    val peer = new BlockedPeer(frames = List(WebSocketFrame.ping))
    assertEquals(
      ox.timeout(2.seconds)(blockedTransport(peer = peer).receive()),
      Left(ObsError.Timeout(operation = "write")),
    )
    assert(peer.finished.await(10, java.util.concurrent.TimeUnit.SECONDS))

  test("close deadline aborts an uninterruptible close before joining its worker"):
    val peer = new BlockedPeer(frames = Nil)
    ox.timeout(2.seconds)(blockedTransport(peer = peer).close())
    assert(peer.finished.await(10, java.util.concurrent.TimeUnit.SECONDS))

  test("caller interruption aborts an in-progress write before the scope can join it"):
    val peer = new BlockedPeer(frames = Nil)
    ox.timeout(2.seconds):
      ox.supervised:
        val sending = ox.forkCancellable(blockedTransport(peer = peer).send(text = "{}"))
        peer.awaitWrite()
        val _ = sending.cancel()
    assert(peer.finished.await(10, java.util.concurrent.TimeUnit.SECONDS))

  /** Models a foreign backend whose read blocks indefinitely until its socket is aborted. */
  final private class SilentPeer(frames: List[WebSocketFrame] = Nil) extends FakeSocket(frames = frames):
    private val started                          = new java.util.concurrent.CountDownLatch(1)
    private val gate                             = new java.util.concurrent.Semaphore(0)
    @volatile var aborted                        = false
    override def receive(): Task[WebSocketFrame] =
      ZIO.attemptBlocking:
        if hasNextFrame then nextFrame()
        else
          started.countDown()
          gate.acquireUninterruptibly()
          throw new IOException("read aborted")
    override def send(frame: WebSocketFrame, isContinuation: Boolean): Task[Unit] = ZIO.unit
    def awaitRead(): Unit                                                         =
      assert(started.await(5, java.util.concurrent.TimeUnit.SECONDS), "backend read must start")
    def abort(): Unit =
      aborted = true
      gate.release(10)

  private def idleTransport(
    peer:            SilentPeer,
    deadline:        FiniteDuration,
    shutdownTimeout: FiniteDuration = 1.second,
  ): ZioTransport =
    transport(
      peer            = peer,
      abort           = () => peer.abort(),
      shutdownTimeout = shutdownTimeout,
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
        val _ = receiving.cancel()
    assert(peer.aborted)

  /** Models a backend operation that fails with an unmapped exception type once the abort lands. */
  final private class CancellingPeer extends FakeSocket(frames = Nil):
    private val started                          = new java.util.concurrent.Semaphore(0)
    private val released                         = new java.util.concurrent.Semaphore(0)
    override def receive(): Task[WebSocketFrame] = ZIO.die(new UnsupportedOperationException)
    override def send(frame: WebSocketFrame, isContinuation: Boolean): Task[Unit] =
      ZIO.attemptBlocking:
        started.release()
        released.acquireUninterruptibly()
        throw new java.util.concurrent.CancellationException("pool cancelled after abort")
    def awaitSend(): Unit =
      assert(started.tryAcquire(5, java.util.concurrent.TimeUnit.SECONDS), "backend send must start")
    def abort(): Unit = released.release(10)

  test("a post-abort write failure maps to a transport error instead of a foreign defect"):
    val peer      = new CancellingPeer
    val result    = new java.util.concurrent.LinkedBlockingQueue[Either[ObsError, Unit]]()
    val transport = this.transport(
      peer            = peer,
      abort           = () => peer.abort(),
      shutdownTimeout = 40.millis,
      writeTimeout    = 10.seconds,
    )
    val sending = new Thread(() => result.put(transport.send(text = "{}")))
    sending.setDaemon(true)
    sending.start()
    try
      peer.awaitSend()
      transport.close()
      sending.join(5000)
      assert(!sending.isAlive, "The guarded send must finish promptly")
      val sent = result.poll(5, java.util.concurrent.TimeUnit.SECONDS)
      assert(sent != null, "The send must produce a result instead of dying with the foreign exception")
      assertEquals(sent, Left(ObsError.Transport(message = closedWebSocketMessage, closeCode = None)))
    finally
      peer.abort()
      sending.interrupt()
      sending.join(2000)

  test("non-close WebSocketException maps to a retryable operation failure"):
    val failure = new sttp.ws.WebSocketBufferFull(1)
    assertEquals(
      transport(peer = new Peer(frames = Nil, failure = Some(failure))).receive(),
      Left(ObsError.Transport(message = "WebSocket operation failed")),
    )

  test("default transport parameters send and receive without explicit write or idle timeouts"):
    val peer      = new Peer(frames = List(WebSocketFrame.text("{}")))
    val defaulted = new ZioTransport(
      socket          = peer,
      maxMessageBytes = 1024,
      shutdownTimeout = 1.second,
      abortConnection = () => (),
    )
    assertEquals(defaulted.send(text = "{}"), Right(()))
    assertEquals(defaulted.receive(), Right("{}"))
    assertEquals(peer.sent, List(WebSocketFrame.text("{}")))
