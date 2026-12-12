package com.worxbend.obs.websocket.client.transport.sttp

import com.worxbend.obs.websocket.client.reconnect.ReconnectPolicy
import com.worxbend.obs.websocket.client.{ObsConfig, ObsError}
import _root_.sttp.client4.GenericRequest
import _root_.sttp.client4.testing.{ResponseStub, WebSocketSyncBackendStub}
import _root_.sttp.client4.ws.SyncWebSocket
import _root_.sttp.model.Headers
import _root_.sttp.monad.{IdentityMonad, MonadError}
import _root_.sttp.shared.Identity
import _root_.sttp.ws.{WebSocket, WebSocketClosed, WebSocketException, WebSocketFrame}
import java.io.IOException
import java.util.concurrent.{ExecutionException, Semaphore, TimeUnit}
import munit.FunSuite
import scala.concurrent.duration.*

class SttpTransportSuite extends FunSuite:
  private val incomingSizeLimitMessage: String   = "Incoming message exceeds configured byte limit"
  private val closedWebSocketMessage: String     = "WebSocket closed"
  private val peerReleaseTimeout: FiniteDuration = 5.seconds

  /** Scripted peer: replays `frames` in order and fails the test if a read outruns the script. */
  abstract private class FakeSocket(frames: List[WebSocketFrame]) extends WebSocket[Identity]:
    private var remaining                             = frames
    override def isOpen(): Boolean                    = true
    override val upgradeHeaders: Headers              = Headers(Nil)
    implicit override val monad: MonadError[Identity] = IdentityMonad
    protected def hasNextFrame: Boolean               = remaining.nonEmpty
    protected def nextFrame(): WebSocketFrame         = remaining match
      case frame :: rest =>
        remaining = rest
        frame
      case Nil => fail("peer script exhausted")

  /** Waits for an abort to release `gate`, ignoring interruption like a foreign backend does, but gives up after
    * [[peerReleaseTimeout]] so a missing abort fails the test instead of hanging it. Restores the interrupt flag.
    */
  private def awaitRelease(gate: Semaphore): Boolean =
    val deadline    = System.nanoTime() + peerReleaseTimeout.toNanos
    var interrupted = false
    var acquired    = false
    var waiting     = true
    while waiting do
      try
        acquired = gate.tryAcquire(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)
        waiting  = false
      catch case _: InterruptedException => interrupted = true
    if interrupted then Thread.currentThread().interrupt()
    acquired

  final private class Peer(frames: List[WebSocketFrame], failure: Option[Exception] = None) extends FakeSocket(frames):
    var sent: List[WebSocketFrame]         = Nil
    override def receive(): WebSocketFrame = failure match
      case Some(error) => throw error
      case None        => nextFrame()
    override def send(frame: WebSocketFrame, isContinuation: Boolean): Unit =
      failure.foreach(throw _)
      sent = sent :+ frame

  private def transport(
    peer:            WebSocket[Identity],
    limit:           Int = 1024,
    abort:           () => Unit = () => (),
    shutdownTimeout: FiniteDuration = 1.second,
    writeTimeout:    FiniteDuration = SttpOptions.DefaultWriteTimeout,
  ): SttpTransport =
    new SttpTransport(
      socket          = new SyncWebSocket(peer),
      maxMessageBytes = limit,
      shutdownTimeout = shutdownTimeout,
      abortConnection = abort,
      writeTimeout    = writeTimeout,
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
      Left(ObsError.Transport(message = "WebSocket I/O failed")),
    )

  test("failed future I/O cause maps like a direct I/O failure, redacted"):
    assertEquals(
      transport(peer = new Peer(frames = Nil, failure = Some(new ExecutionException(new IOException("secret")))))
        .receive(),
      Left(ObsError.Transport(message = "WebSocket I/O failed")),
    )

  test("failed future close cause keeps the close code"):
    val closed = WebSocketClosed(frame = Some(WebSocketFrame.Close(statusCode = 4009, reasonText = "secret")))
    assertEquals(
      transport(peer = new Peer(frames = Nil, failure = Some(new ExecutionException(closed)))).receive(),
      Left(ObsError.Transport(message = closedWebSocketMessage, closeCode = Some(4009))),
    )

  test("failed future with non-I/O cause stays a redacted operation failure"):
    assertEquals(
      transport(peer =
        new Peer(frames = Nil, failure = Some(new ExecutionException(new IllegalStateException("secret"))))
      )
        .receive(),
      Left(ObsError.Transport(message = "WebSocket operation failed")),
    )

  test("failed future with fatal cause propagates unchanged"):
    val fatal  = new InterruptedException("interrupted")
    val thrown =
      try
        val _ = transport(peer = new Peer(frames = Nil, failure = Some(new ExecutionException(fatal)))).receive()
        fail(message = "expected fatal cause to propagate")
      catch case caught: InterruptedException => caught
    assert(thrown eq fatal)

  test("backend send rejection is a redacted transport failure, not a thrown exception"):
    val rejected = new WebSocketException("secret") {}
    assertEquals(
      transport(peer = new Peer(frames = Nil, failure = Some(rejected))).send(text = "{}"),
      Left(ObsError.Transport(message = "WebSocket operation failed", closeCode = None)),
    )

  test("outgoing byte limit rejects before sending"):
    val peer = new Peer(frames = Nil)
    assertEquals(
      transport(peer = peer, limit = 1).send(text = "é"),
      Left(ObsError.MessageTooLarge(message = "Outgoing message exceeds configured byte limit")),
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

  test("socket acquired after the deadline is still released by the enclosing scope"):
    val peer    = new Peer(frames = Nil)
    val backend = WebSocketSyncBackendStub.whenAnyRequest.thenRespondF: (_: GenericRequest[?, ?]) =>
      // Models a finite backend upgrade deadline exceeding the caller deadline.
      ox.sleep(50.millis)
      ResponseStub.exact(Right(new SyncWebSocket(peer)))
    var aborted = false
    assertEquals(
      SttpObsClient.withBackend(
        backend = backend,
        config  = ObsConfig(connectionTimeout = 5.millis),
        () =>
          assertEquals(peer.sent, List(WebSocketFrame.close))
          aborted = true,
      )(_ => ()),
      Left(ObsError.Timeout(operation = "connection")),
    )
    assertEquals(peer.sent, List(WebSocketFrame.close))
    assert(aborted)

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
      Left(ObsError.MessageTooLarge(message = "Outgoing message exceeds configured byte limit")),
    )

  /** Models a foreign backend whose write ignores interruption but unblocks when its socket is aborted. */
  final private class BlockedPeer(frames: List[WebSocketFrame]) extends FakeSocket(frames):
    private val started                    = ox.channels.Channel.buffered[Unit](1)
    private val released                   = new Semaphore(0)
    val finished                           = new java.util.concurrent.atomic.AtomicBoolean(false)
    override def receive(): WebSocketFrame = nextFrame()
    override def send(frame: WebSocketFrame, isContinuation: Boolean): Unit =
      val _ = started.trySendOrClosed(())
      finished.set(awaitRelease(gate = released))
    def awaitWrite(): Unit = started.receive()
    def abort(): Unit      = released.release(10)

  private def blockedTransport(peer: BlockedPeer): SttpTransport =
    new SttpTransport(
      socket          = new SyncWebSocket(peer),
      maxMessageBytes = 1024,
      shutdownTimeout = 40.millis,
      () => peer.abort(),
      writeTimeout = 40.millis,
    )

  test("write deadline aborts an uninterruptible foreign send before joining its worker"):
    val peer   = new BlockedPeer(frames = Nil)
    val result = ox.timeout(2.seconds)(blockedTransport(peer = peer).send(text = "{}"))
    assertEquals(result, Left(ObsError.Timeout(operation = "write")))
    assert(peer.finished.get())

  test("pong write deadline terminates receive without waiting for the next frame"):
    val peer = new BlockedPeer(frames = List(WebSocketFrame.ping))
    assertEquals(
      ox.timeout(2.seconds)(blockedTransport(peer = peer).receive()),
      Left(ObsError.Timeout(operation = "write")),
    )
    assert(peer.finished.get())

  test("close deadline aborts an uninterruptible close before joining its worker"):
    val peer = new BlockedPeer(frames = Nil)
    ox.timeout(2.seconds)(blockedTransport(peer = peer).close())
    assert(peer.finished.get())

  test("caller interruption aborts an in-progress write before the scope can join it"):
    val peer = new BlockedPeer(frames = Nil)
    ox.supervised:
      val sending = ox.forkCancellable(blockedTransport(peer = peer).send(text = "{}"))
      peer.awaitWrite()
      val _ = sending.cancel()
      assert(peer.finished.get())

  /** Models a foreign backend whose read blocks indefinitely until its socket is aborted. */
  final private class SilentPeer(frames: List[WebSocketFrame] = Nil) extends FakeSocket(frames):
    private val started                    = ox.channels.Channel.buffered[Unit](1)
    private val gate                       = new Semaphore(0)
    @volatile var aborted                  = false
    override def receive(): WebSocketFrame =
      if hasNextFrame then nextFrame()
      else
        val _ = started.trySendOrClosed(())
        // `aborted` already records whether the release came from abort(); a timeout leaves it false.
        val _ = awaitRelease(gate = gate)
        throw new IOException("read aborted")
    override def send(frame: WebSocketFrame, isContinuation: Boolean): Unit = ()
    def awaitRead(): Unit                                                   = started.receive()
    def abort(): Unit                                                       =
      aborted = true
      gate.release(10)

  private def idleTransport(
    peer:            SilentPeer,
    deadline:        FiniteDuration,
    shutdownTimeout: FiniteDuration = 1.second,
  ): SttpTransport =
    new SttpTransport(
      socket          = new SyncWebSocket(peer),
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
    result.left.foreach(error => assert(ReconnectPolicy.isRetryable(error = error)))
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
        assertEquals(receiving.join(), Left(ObsError.Transport(message = "WebSocket I/O failed")))
    assert(peer.aborted)

  test("caller interruption aborts a receive waiting inside the idle deadline"):
    val peer      = new SilentPeer
    val transport = idleTransport(peer = peer, deadline = 10.seconds)
    ox.supervised:
      val receiving = ox.forkCancellable(transport.receive())
      peer.awaitRead()
      val _ = receiving.cancel()
    assert(peer.aborted)

  /** Models a backend operation that fails with an unmapped exception type once the abort lands. */
  final private class CancellingPeer extends FakeSocket(frames = Nil):
    private val started                                                     = new Semaphore(0)
    private val released                                                    = new Semaphore(0)
    override def receive(): WebSocketFrame                                  = throw new UnsupportedOperationException
    override def send(frame: WebSocketFrame, isContinuation: Boolean): Unit =
      started.release()
      // The test asserts the mapped send result; a missing abort surfaces there after the bounded wait.
      val _ = awaitRelease(gate = released)
      throw new java.util.concurrent.CancellationException("pool cancelled after abort")
    def awaitSend(): Unit = assert(started.tryAcquire(5, TimeUnit.SECONDS))
    def abort(): Unit     = released.release(10)

  test("a post-abort write failure maps to a transport error instead of a foreign defect"):
    val peer   = new CancellingPeer
    val result = new java.util.concurrent.LinkedBlockingQueue[Either[ObsError, Unit]]()
    val socket = transport(
      peer            = peer,
      abort           = () => peer.abort(),
      shutdownTimeout = 40.millis,
      writeTimeout    = 10.seconds,
    )
    val sending = new Thread(() => result.put(socket.send(text = "{}")))
    sending.setDaemon(true)
    sending.start()
    peer.awaitSend()
    socket.close()
    sending.join(5000)
    assert(!sending.isAlive, "The guarded send must finish promptly")
    val sent = result.poll(5, java.util.concurrent.TimeUnit.SECONDS)
    assert(sent != null, "The send must produce a result instead of dying with the foreign exception")
    assertEquals(sent, Left(ObsError.Transport(message = closedWebSocketMessage, closeCode = None)))

  test("default transport parameters send and receive without explicit write or idle timeouts"):
    val peer      = new Peer(frames = List(WebSocketFrame.text("{}")))
    val defaulted = new SttpTransport(
      socket          = new SyncWebSocket(peer),
      maxMessageBytes = 1024,
      shutdownTimeout = 1.second,
      abortConnection = () => (),
    )
    assertEquals(defaulted.send(text = "{}"), Right(()))
    assertEquals(defaulted.receive(), Right("{}"))
    assertEquals(peer.sent, List(WebSocketFrame.text("{}")))
