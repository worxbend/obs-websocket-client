package com.worxbend.obs.websocket.client.transport.zio

import _root_.zio.ZIO
import java.io.IOException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicBoolean
import munit.FunSuite
import scala.concurrent.duration.*

class ZioRunnerSuite extends FunSuite:
  test("await returns the effect result"):
    assertEquals(ZioRunner.await(effect = ZIO.succeed(42)), 42)

  test("await rethrows effect failures unchanged"):
    val error  = new IOException("secret")
    val thrown = intercept[IOException]:
      ZioRunner.await(effect = ZIO.fail(error))
    assertEquals(thrown, error)

  test("a causeless ExecutionException failure is rethrown unchanged"):
    val error  = new java.util.concurrent.ExecutionException("bare", null)
    val thrown = intercept[java.util.concurrent.ExecutionException]:
      ZioRunner.await(effect = ZIO.fail(error))
    assertEquals(thrown, error)

  test("an ExecutionException with a non-fatal cause is rethrown unchanged"):
    val error  = new java.util.concurrent.ExecutionException("wrapped", new IOException("cause"))
    val thrown = intercept[java.util.concurrent.ExecutionException]:
      ZioRunner.await(effect = ZIO.fail(error))
    assertEquals(thrown, error)

  test("completed unwraps a fatal ExecutionException cause"):
    val interrupted = new InterruptedException("fatal")
    // munit's intercept rethrows fatal throwables, so catch the InterruptedException directly.
    val thrown =
      try
        ZioRunner.completed(outcome = scala.util.Failure(new java.util.concurrent.ExecutionException(interrupted)))
        None
      catch case error: InterruptedException => Some(error)
    assertEquals(thrown, Some(interrupted))

  test("completed unwraps a non-fatal Error cause boxed by Promise"):
    val error  = new AssertionError("x")
    val thrown =
      try
        ZioRunner.completed(outcome = scala.util.Failure(new java.util.concurrent.ExecutionException(error)))
        None
      catch case caught: AssertionError => Some(caught)
    assertEquals(thrown, Some(error))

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

  private def isParked(thread: Thread): Boolean =
    val state = thread.getState
    state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING
