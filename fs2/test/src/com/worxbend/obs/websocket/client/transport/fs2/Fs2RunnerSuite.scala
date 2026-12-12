package com.worxbend.obs.websocket.client.transport.fs2

import cats.effect.IO
import java.io.IOException
import java.util.concurrent.{CancellationException, CountDownLatch, ExecutionException, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.util.{Failure, Success}
import munit.FunSuite
import scala.concurrent.duration.*

class Fs2RunnerSuite extends FunSuite:
  test("await returns the effect result"):
    assertEquals(Fs2Runner.await(effect = IO.pure(42)), 42)

  test("await rethrows effect failures unchanged"):
    val error  = new IOException("secret")
    val thrown = intercept[IOException]:
      Fs2Runner.await(effect = IO.raiseError(error))
    assertEquals(thrown, error)

  test("a causeless ExecutionException failure is rethrown unchanged"):
    val error  = new ExecutionException("bare", null)
    val thrown = intercept[ExecutionException]:
      Fs2Runner.await(effect = IO.raiseError(error))
    assertEquals(thrown, error)

  test("an independently canceled effect publishes completion after its finalizer"):
    val finalized = new AtomicBoolean(false)
    val effect    = (IO.canceled *> IO.never[Int]).onCancel(IO(finalized.set(true)))
    val result    = ox.timeoutOption(2.seconds):
      intercept[CancellationException]:
        Fs2Runner.await(effect = effect)
    assert(result.nonEmpty, "Independent cancellation must finish without interrupting the waiter")
    assert(finalized.get())

  test("an ordinary wrapped failure is not mistaken for Promise fatal boxing"):
    val cause  = new IOException("ordinary cause")
    val error  = new ExecutionException(cause)
    val thrown = intercept[ExecutionException]:
      Fs2Runner.await(effect = IO.raiseError(error))
    assert(thrown eq error)
    assert(thrown.getCause eq cause)

  test("only the outer fatal failure channel is unboxed"):
    val wrapped  = new ExecutionException(new LinkageError("fatal"))
    val ordinary = intercept[ExecutionException]:
      Fs2Runner.completed[Int](outcome = Success(Left(wrapped)))
    assert(ordinary eq wrapped)

  test("unwrap rethrows a Promise-boxed fatal cause bare"):
    val fatal = new LinkageError("fatal")
    assert(thrownFatal(body = Fs2Runner.unwrap[Int](outcome = Failure(new ExecutionException(fatal)))).exists(_ eq
      fatal))
    val assertion = new AssertionError("boxed assertion")
    val thrown    = intercept[AssertionError]:
      Fs2Runner.unwrap[Int](outcome = Failure(new ExecutionException(assertion)))
    assert(thrown eq assertion)
    assertEquals(Fs2Runner.unwrap(outcome = Success(5)), 5)

  test("unwrap keeps an ExecutionException whose cause is non-fatal"):
    val cause   = new IOException("non-fatal")
    val wrapped = new ExecutionException(cause)
    val thrown  = intercept[ExecutionException]:
      Fs2Runner.unwrap[Int](outcome = Failure(wrapped))
    assert(thrown eq wrapped)
    assert(thrown.getCause eq cause)

  test("interruption does not wait for native cancellation finalizers"):
    val started    = new CountDownLatch(1)
    val finalizing = new CountDownLatch(1)
    val release    = new CountDownLatch(1)
    val finalized  = new CountDownLatch(1)
    val effect     = (IO(started.countDown()) *> IO.never[Int]).onCancel(
      IO(finalizing.countDown()) *> IO.blocking(release.await()) *> IO(finalized.countDown())
    )
    try
      assert(
        interruptWaiter(effect = effect, started = started),
        "The waiter must not join a foreign cancellation finalizer",
      )
      assert(finalizing.await(2, TimeUnit.SECONDS))
    finally release.countDown()
    assert(finalized.await(2, TimeUnit.SECONDS))
    assertEquals(Fs2Runner.await(effect = IO.pure(7)), 7)

  test("a late masked success cannot retain or overwrite an interrupted waiter"):
    val started   = new CountDownLatch(1)
    val release   = new CountDownLatch(1)
    val finalized = new CountDownLatch(1)
    val effect    = IO.uncancelable: _ =>
      (IO(started.countDown()) *> IO.blocking(release.await()).as(42)).guarantee(IO(finalized.countDown()))
    try assert(interruptWaiter(effect = effect, started = started))
    finally release.countDown()
    assert(finalized.await(2, TimeUnit.SECONDS))
    assertEquals(Fs2Runner.await(effect = IO.pure(99)), 99)

  test("interruption cancels the fiber and propagates promptly"):
    val started   = new CountDownLatch(1)
    val cancelled = new CountDownLatch(1)
    val effect    = (IO(started.countDown()) *> IO.never[Unit]).onCancel(IO(cancelled.countDown()))
    assert(
      interruptWaiter(effect = effect, started = started, joinMillis = 5000),
      "Interrupted wait must finish promptly",
    )
    assert(cancelled.await(2, TimeUnit.SECONDS), "Interruption must cancel the underlying cats-effect fiber")

  /** The `LinkageError` that `body` throws, if any. */
  private def thrownFatal(body: => Any): Option[Throwable] =
    try
      val _ = body
      None
    catch case error: LinkageError => Some(error)

  /** Runs `Fs2Runner.await(effect)` on a fresh thread, interrupts it once `started` opens, and reports whether the
    * waiter finished within `joinMillis` by throwing InterruptedException. The thread never outlives the call.
    */
  private def interruptWaiter[A](effect: IO[A], started: CountDownLatch, joinMillis: Long = 2000): Boolean =
    val interrupted = new AtomicBoolean(false)
    val waiting     = new Thread(() =>
      try
        val _ = Fs2Runner.await(effect = effect)
      catch case _: InterruptedException => interrupted.set(true)
    )
    waiting.setDaemon(true)
    waiting.start()
    try
      assert(started.await(2, TimeUnit.SECONDS))
      waiting.interrupt()
      waiting.join(joinMillis)
      !waiting.isAlive && interrupted.get()
    finally
      if waiting.isAlive then
        waiting.interrupt()
        waiting.join(2000)
