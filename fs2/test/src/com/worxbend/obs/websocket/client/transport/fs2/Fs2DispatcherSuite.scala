package com.worxbend.obs.websocket.client.transport.fs2

import cats.effect.IO
import cats.effect.std.Dispatcher
import Fs2Runner.given
import java.io.IOException
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import munit.FunSuite
import scala.concurrent.{Future, Promise}
import scala.util.{Failure, Success, Try}

/** Release of an owned dispatcher whose allocation an interrupt raced. */
class Fs2DispatcherSuite extends FunSuite:
  test("an already published dispatcher is released when allocation is interrupted"):
    val _                     = Thread.interrupted()
    val (dispatcher, release) = Dispatcher.parallel[IO].allocated.unsafeRunSync()
    Fs2Dispatcher.releaseInterruptedAllocation(
      pollPublished = () => Some(Success((dispatcher, release))),
      cancel        = () => Future.successful(()),
    )
    assertDispatcherClosed(dispatcher)

  test("a dispatcher published only after cancellation is released and the cancel is awaited"):
    val _                     = Thread.interrupted()
    val (dispatcher, release) = Dispatcher.parallel[IO].allocated.unsafeRunSync()
    val polls                 = new AtomicInteger()
    val firstPoll             = new CountDownLatch(1)
    val cancelGate            = Promise[Unit]()
    inBackground(gate = cancelGate)(
      Fs2Dispatcher.releaseInterruptedAllocation(
        pollPublished = () =>
          if polls.getAndIncrement() == 0 then
            firstPoll.countDown()
            None
          else Some(Success((dispatcher, release))),
        cancel = () => cancelGate.future,
      )
    ): (waiting, outcome) =>
      assert(firstPoll.await(2, TimeUnit.SECONDS))
      assert(waiting.isAlive)
      assertDispatcherOpen(dispatcher)
      val _ = cancelGate.success(())
      waiting.join(2000)
      assertEquals(outcome.value, Some(Success(())))
      assertDispatcherClosed(dispatcher)

  test("an interrupted allocation with no published dispatcher waits for cancellation"):
    val _          = Thread.interrupted()
    val cancelGate = Promise[Unit]()
    val started    = new CountDownLatch(1)
    inBackground(gate = cancelGate)(
      Fs2Dispatcher.releaseInterruptedAllocation(
        pollPublished = () => None,
        cancel        = () =>
          started.countDown()
          cancelGate.future,
      )
    ): (waiting, outcome) =>
      assert(started.await(2, TimeUnit.SECONDS))
      assert(waiting.isAlive)
      val _ = cancelGate.success(())
      waiting.join(2000)
      assertEquals(outcome.value, Some(Success(())))

  test("a failing published release still waits for cancellation, then rethrows the release failure"):
    val _                     = Thread.interrupted()
    val (dispatcher, release) = Dispatcher.parallel[IO].allocated.unsafeRunSync()
    val failure               = new IOException("release failed")
    val cancelGate            = Promise[Unit]()
    val started               = new CountDownLatch(1)
    try inBackground(gate = cancelGate)(
        Fs2Dispatcher.releaseInterruptedAllocation(
          pollPublished = () => Some(Success((dispatcher, IO.raiseError(failure)))),
          cancel        = () =>
            started.countDown()
            cancelGate.future,
        )
      ): (waiting, outcome) =>
        assert(started.await(2, TimeUnit.SECONDS))
        waiting.join(100)
        assert(waiting.isAlive, "The release failure must not skip awaiting cancellation")
        val _ = cancelGate.success(())
        waiting.join(2000)
        assertEquals(outcome.value, Some(Failure(failure)))
    finally release.unsafeRunSync()

  test("a failed allocation publishes nothing to release and returns once cancellation completes"):
    val started    = new CountDownLatch(1)
    val cancelGate = Promise[Unit]()
    inBackground(gate = cancelGate)(
      Fs2Dispatcher.releaseInterruptedAllocation(
        pollPublished = () => Some(Failure(new IllegalStateException("allocation failed"))),
        cancel        = () =>
          started.countDown()
          cancelGate.future,
      )
    ): (waiting, outcome) =>
      assert(started.await(2, TimeUnit.SECONDS))
      waiting.join(100)
      assert(waiting.isAlive, "Failed allocation must still await cancellation")
      val _ = cancelGate.success(())
      waiting.join(2000)
      assertEquals(outcome.value, Some(Success(())))

  test("interrupted allocation attaches release failures as suppressed and preserves the interrupt flag"):
    val _       = Thread.interrupted()
    val failure = new IOException("cancel failed")
    val pending = Promise[(Dispatcher[IO], IO[Unit])]()
    Thread.currentThread().interrupt()
    val thrown =
      try
        ox.resourceScope:
          try
            val _ = Fs2Dispatcher.allocateWith(start = () => (pending.future, () => Future.failed(failure)))
            fail("Interrupted allocation must throw InterruptedException")
          catch
            case error: InterruptedException =>
              assert(Thread.currentThread().isInterrupted, "Interrupt flag must stay restored")
              error
      finally
        val _ = Thread.interrupted()
    assertEquals(thrown.getSuppressed.toList, List(failure))

  /** Runs `body` on a background thread and records its outcome. Opens `gate` and stops the thread afterwards. */
  private def inBackground(gate: Promise[Unit])(body: => Unit)(supervise: (Thread, Future[Unit]) => Unit): Unit =
    val outcome = Promise[Unit]()
    val thread  = new Thread(() =>
      val _ = outcome.complete(Try(body))
    )
    thread.setDaemon(true)
    thread.start()
    try supervise(thread, outcome.future)
    finally
      val _ = gate.trySuccess(())
      thread.interrupt()
      thread.join(2000)

  private def assertDispatcherOpen(dispatcher: Dispatcher[IO]): Unit =
    dispatcher.unsafeRunAndForget(IO.unit)

  private def assertDispatcherClosed(dispatcher: Dispatcher[IO]): Unit =
    val closed = intercept[IllegalStateException]:
      dispatcher.unsafeRunAndForget(IO.unit)
    assertEquals(closed.getMessage, "Dispatcher already closed")
