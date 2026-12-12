package com.worxbend.obs.websocket.client.transport.fs2

import com.worxbend.obs.websocket.client.ObsError
import com.worxbend.obs.websocket.client.reconnect.ReconnectPolicy
import cats.effect.IO
import java.io.IOException
import java.util.concurrent.{CancellationException, CountDownLatch, LinkedBlockingQueue, Semaphore, TimeUnit}
import munit.FunSuite
import scala.concurrent.duration.*
import sttp.client4.impl.cats.CatsMonadAsyncError
import sttp.model.Headers
import sttp.monad.MonadError
import sttp.ws.{WebSocket, WebSocketClosed, WebSocketFrame}

class Fs2TransportSuite extends FunSuite:
  private val incomingSizeLimitMessage: String   = "Incoming message exceeds configured byte limit"
  private val closedWebSocketMessage: String     = "WebSocket closed"
  private val ioFailedMessage: String            = "WebSocket I/O failed"
  private val outgoingSizeLimitMessage: String   = "Outgoing message exceeds configured byte limit"
  private val tooLarge: Either[ObsError, String] = Left(ObsError.MessageTooLarge(message = incomingSizeLimitMessage))

  /** Shared scaffolding for the scripted peers: an always-open socket that replays `frames` in order. */
  abstract private class FakeSocket(frames: List[WebSocketFrame]) extends WebSocket[IO]:
    @volatile private var remaining           = frames
    protected def hasFrames: Boolean          = remaining.nonEmpty
    protected def nextFrame(): WebSocketFrame =
      val frame = remaining.head
      remaining = remaining.tail
      frame
    override def isOpen(): IO[Boolean]          = IO.pure(true)
    override val upgradeHeaders: Headers        = Headers(Nil)
    implicit override val monad: MonadError[IO] = new CatsMonadAsyncError[IO]

  final private class Peer(frames: List[WebSocketFrame], failure: Option[Throwable] = None)
      extends FakeSocket(frames = frames):
    @volatile var sent: List[WebSocketFrame]   = Nil
    override def receive(): IO[WebSocketFrame] = failure match
      case Some(error) => IO.raiseError(error)
      case None        => IO.delay(nextFrame())
    override def send(frame: WebSocketFrame, isContinuation: Boolean): IO[Unit] = failure match
      case Some(error) => IO.raiseError(error)
      case None        =>
        IO.delay:
          sent = sent :+ frame

  private def transport(
    peer:            WebSocket[IO],
    limit:           Int = 1024,
    abort:           () => Unit = () => (),
    shutdownTimeout: FiniteDuration = 1.second,
    writeTimeout:    FiniteDuration = Fs2Options.DefaultWriteTimeout,
    readIdleTimeout: Option[FiniteDuration] = None,
  ): Fs2Transport =
    new Fs2Transport(
      socket          = peer,
      maxMessageBytes = limit,
      shutdownTimeout = shutdownTimeout,
      abortConnection = abort,
      writeTimeout    = writeTimeout,
      readIdleTimeout = readIdleTimeout,
    )

  /** Receives one single-frame text message under `limit` incoming bytes. */
  private def receiveSingle(text: String, limit: Int): Either[ObsError, String] =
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

  test("incoming limit counts UTF-8 bytes across fragments"):
    val peer = new Peer(frames = List(WebSocketFrame.Text("é", false, None), WebSocketFrame.text("é")))
    assertEquals(transport(peer = peer, limit = 3).receive(), tooLarge)

  test("incoming limit breach aborts the connection"):
    var aborted = false
    val peer    = new Peer(frames = List(WebSocketFrame.Text("é", false, None), WebSocketFrame.text("é")))
    val socket  = transport(peer = peer, limit = 3, abort = () => aborted = true)
    assertEquals(socket.receive(), tooLarge)
    assert(aborted)

  test("exact byte limit is accepted"):
    assertEquals(receiveSingle(text = "é", limit = 2), Right("é"))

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

  test("non-close WebSocketException maps to a retryable operation failure"):
    val failure = new sttp.ws.WebSocketBufferFull(1)
    assertEquals(
      transport(peer = new Peer(frames = Nil, failure = Some(failure))).receive(),
      Left(ObsError.Transport(message = "WebSocket operation failed")),
    )

  test("an unmapped backend failure before any abort propagates as the original defect"):
    val defect = new UnsupportedOperationException("defect")
    val thrown = intercept[UnsupportedOperationException]:
      transport(peer = new Peer(frames = Nil, failure = Some(defect))).receive()
    assert(thrown eq defect)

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
    var aborted = false
    val peer    = new Peer(frames = Nil)
    transport(peer = peer, abort = () => aborted = true).close()
    assertEquals(peer.sent, List(WebSocketFrame.close))
    assert(aborted, "close must force the abort even after a clean close frame")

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
    assertEquals(receiveSingle(text = lone, limit = 4), Right(lone))
    assertEquals(receiveSingle(text = lone, limit = 3), tooLarge)

  test("multi-byte characters at the exact limit pass while one byte over fails"):
    val threeBytes = "€"            // U+20AC
    val fourBytes  = "\uD83D\uDE00" // U+1F600, a surrogate pair
    assertEquals(receiveSingle(text = threeBytes, limit = 3), Right(threeBytes))
    assertEquals(receiveSingle(text = threeBytes, limit = 2), tooLarge)
    assertEquals(receiveSingle(text = fourBytes, limit = 4), Right(fourBytes))
    assertEquals(receiveSingle(text = fourBytes, limit = 3), tooLarge)

  test("outgoing byte limit accepts multi-byte text exactly at the limit"):
    val peer = new Peer(frames = Nil)
    assertEquals(transport(peer = peer, limit = 2).send(text = "é"), Right(()))
    assertEquals(peer.sent, List(WebSocketFrame.text("é")))
    assertEquals(
      transport(peer = new Peer(frames = Nil), limit = 2).send(text = "€"),
      Left(ObsError.MessageTooLarge(message = outgoingSizeLimitMessage)),
    )

  /** A backend operation that signals it has started, then blocks uninterruptibly until the socket is aborted. */
  final private class Gate:
    /** open() releases this many blocked operations; Int.MaxValue would overflow on a second open(). */
    private val MaxBlockedOperations = 10
    private val started              = new CountDownLatch(1)
    private val released             = new Semaphore(0)
    def enter(): Unit                =
      started.countDown()
      released.acquireUninterruptibly()
    def awaitEntered(what: String): Unit =
      assert(started.await(5, TimeUnit.SECONDS), s"backend $what must start")
    def open(): Unit = released.release(MaxBlockedOperations)

  /** Models a foreign backend whose write ignores interruption but unblocks when its socket is aborted. The foreign
    * write runs on a cats-effect worker thread, which scope joins cannot await, so completion is signalled through a latch.
    */
  final private class BlockedPeer(frames: List[WebSocketFrame]) extends FakeSocket(frames = frames):
    private val gate                                                            = new Gate
    val finished                                                                = new CountDownLatch(1)
    override def receive(): IO[WebSocketFrame]                                  = IO.delay(nextFrame())
    override def send(frame: WebSocketFrame, isContinuation: Boolean): IO[Unit] =
      IO.blocking:
        gate.enter()
        finished.countDown()
    def awaitWrite(): Unit = gate.awaitEntered(what = "write")
    def abort(): Unit      = gate.open()

  private def blockedTransport(peer: BlockedPeer): Fs2Transport =
    transport(peer = peer, abort = () => peer.abort(), shutdownTimeout = 40.millis, writeTimeout = 40.millis)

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
        val _ = sending.cancel()
    assert(peer.finished.await(10, TimeUnit.SECONDS))

  /** Models a foreign backend whose read blocks indefinitely until its socket is aborted. */
  final private class SilentPeer(frames: List[WebSocketFrame] = Nil) extends FakeSocket(frames = frames):
    private val gate                           = new Gate
    @volatile var aborted                      = false
    override def receive(): IO[WebSocketFrame] =
      IO.blocking:
        if hasFrames then nextFrame()
        else
          gate.enter()
          throw new IOException("read aborted")
    override def send(frame: WebSocketFrame, isContinuation: Boolean): IO[Unit] = IO.unit
    def awaitRead(): Unit                                                       = gate.awaitEntered(what = "read")
    def abort(): Unit                                                           =
      aborted = true
      gate.open()

  private def idleTransport(
    peer:            SilentPeer,
    deadline:        FiniteDuration,
    shutdownTimeout: FiniteDuration = 1.second,
  ): Fs2Transport =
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
    assert(ReconnectPolicy.isRetryable(error = ObsError.Timeout(operation = "read")))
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
    val peer = new SilentPeer
    val idle = idleTransport(peer = peer, deadline = 10.seconds, shutdownTimeout = 40.millis)
    ox.timeout(2.seconds):
      ox.supervised:
        val receiving = ox.fork(idle.receive())
        peer.awaitRead()
        idle.close()
        assertEquals(receiving.join(), Left(ObsError.Transport(message = ioFailedMessage)))
    assert(peer.aborted)

  test("caller interruption aborts a receive waiting inside the idle deadline"):
    val peer = new SilentPeer
    val idle = idleTransport(peer = peer, deadline = 10.seconds)
    ox.timeout(2.seconds):
      ox.supervised:
        val receiving = ox.forkCancellable(idle.receive())
        peer.awaitRead()
        val _ = receiving.cancel()
    assert(peer.aborted)

  /** Models a backend operation that fails with an unmapped exception type once the abort lands. */
  final private class CancellingPeer extends FakeSocket(frames = Nil):
    private val gate = new Gate
    // Only send is exercised; a receive here is a test bug.
    override def receive(): IO[WebSocketFrame] =
      IO.raiseError(new UnsupportedOperationException("CancellingPeer models only send"))
    override def send(frame: WebSocketFrame, isContinuation: Boolean): IO[Unit] =
      IO.blocking:
        gate.enter()
        throw new CancellationException("pool cancelled after abort")
    def awaitSend(): Unit = gate.awaitEntered(what = "send")
    def abort(): Unit     = gate.open()

  test("a post-abort write failure maps to a transport error instead of a foreign defect"):
    val peer    = new CancellingPeer
    val result  = new LinkedBlockingQueue[Either[ObsError, Unit]]()
    val guarded =
      transport(peer = peer, abort = () => peer.abort(), shutdownTimeout = 40.millis, writeTimeout = 10.seconds)
    val sending = new Thread(() => result.put(guarded.send(text = "{}")))
    sending.setDaemon(true)
    sending.start()
    try
      peer.awaitSend()
      guarded.close()
      sending.join(5000)
      assert(!sending.isAlive, "The guarded send must finish promptly")
      val sent = result.poll(5, TimeUnit.SECONDS)
      assert(sent != null, "The send must produce a result instead of dying with the foreign exception")
      assertEquals(sent, Left(ObsError.Transport(message = closedWebSocketMessage, closeCode = None)))
    finally
      peer.abort()
      sending.interrupt()
      sending.join(2000)

  test("default transport timeouts allow normal send and receive without an idle deadline"):
    val peer      = new Peer(frames = List(WebSocketFrame.text("{}")))
    val transport = new Fs2Transport(
      socket          = peer,
      maxMessageBytes = 1024,
      shutdownTimeout = 1.second,
      abortConnection = () => (),
    )
    assertEquals(transport.send(text = "{}"), Right(()))
    assertEquals(transport.receive(), Right("{}"))
    assertEquals(peer.sent, List(WebSocketFrame.text("{}")))
