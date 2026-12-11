package com.worxbend.obs.websocket.client.transport.zio

import _root_.zio.ZIO
import java.io.IOException
import java.util.concurrent.{CountDownLatch, ExecutionException}
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicBoolean
import munit.FunSuite
import scala.concurrent.duration.*
import scala.reflect.ClassTag
import scala.util.Failure

class ZioRunnerSuite extends FunSuite:
  test("await returns the effect result"):
    assertEquals(ZioRunner.await(effect = ZIO.succeed(42)), 42)

  test("await rethrows effect failures unchanged"):
    val error  = new IOException("secret")
    val thrown = intercept[IOException]:
      ZioRunner.await(effect = ZIO.fail(error))
    assertEquals(thrown, error)

  test("a causeless ExecutionException failure is rethrown unchanged"):
    val error  = new ExecutionException("bare", null)
    val thrown = intercept[ExecutionException]:
      ZioRunner.await(effect = ZIO.fail(error))
    assertEquals(thrown, error)

  test("an ExecutionException with a non-fatal cause is rethrown unchanged"):
    val error  = new ExecutionException("wrapped", new IOException("cause"))
    val thrown = intercept[ExecutionException]:
      ZioRunner.await(effect = ZIO.fail(error))
    assertEquals(thrown, error)

  test("completed unwraps a fatal ExecutionException cause"):
    val interrupted = new InterruptedException("fatal")
    val thrown      = caughtFatal[InterruptedException]:
      ZioRunner.completed(outcome = Failure(new ExecutionException(interrupted)))
    assertEquals(thrown, Some(interrupted))

  test("completed unwraps a non-fatal Error cause boxed by Promise"):
    val error  = new AssertionError("x")
    val thrown = caughtFatal[AssertionError]:
      ZioRunner.completed(outcome = Failure(new ExecutionException(error)))
    assertEquals(thrown, Some(error))

  test("completed unwraps a ControlThrowable cause boxed by Promise"):
    val control = new scala.util.control.ControlThrowable("x") {}
    val thrown  = caughtFatal[scala.util.control.ControlThrowable]:
      ZioRunner.completed(outcome = Failure(new ExecutionException(control)))
    assert(thrown.exists(_ eq control), "The boxed ControlThrowable must be rethrown unchanged")

  test("await rethrows an effect defect unchanged"):
    val error = new IllegalStateException("x")
    assert(intercept[IllegalStateException](ZioRunner.await(effect = ZIO.die(error))) eq error)

  test("interruption cancels the fiber and propagates promptly"):
    val started     = new CountDownLatch(1)
    val cancelled   = new AtomicBoolean(false)
    val interrupted = new AtomicBoolean(false)
    val effect      = ZIO.succeed(started.countDown()) *> ZIO.never.onInterrupt(_ => ZIO.succeed(cancelled.set(true)))
    val waiting     = new Thread(() =>
      try
        ZioRunner.await(effect = effect)
        ()
      catch case _: InterruptedException => interrupted.set(true)
    )
    waiting.setDaemon(true)
    waiting.start()
    try
      assert(started.await(5, SECONDS), "Effect must start")
      // countDown runs inside the fiber before the caller parks; wait until the caller is actually parked.
      val parked = 5.seconds.fromNow
      while !isParked(thread = waiting) && parked.hasTimeLeft() do Thread.sleep(5)
      waiting.interrupt()
      waiting.join(5000)
      assert(!waiting.isAlive, "Interrupted wait must finish promptly")
      assert(interrupted.get())
      val deadline = 2.seconds.fromNow
      while !cancelled.get() && deadline.hasTimeLeft() do Thread.sleep(5)
      assert(cancelled.get(), "Interruption must cancel the underlying ZIO fiber")
    finally
      if waiting.isAlive then
        waiting.interrupt()
        waiting.join(5000)

  /** munit's `intercept` rethrows fatal throwables, so catch `T` directly; `None` means `body` returned normally. */
  private def caughtFatal[T <: Throwable: ClassTag](body: => Unit): Option[T] =
    try
      body
      None
    catch case caught: T => Some(caught)

  private def isParked(thread: Thread): Boolean =
    val state = thread.getState
    state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING
