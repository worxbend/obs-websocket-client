package com.worxbend.obs.websocket.client.transport

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.*
import scala.util.{Failure, Success}

class FutureAwaitSuite extends munit.FunSuite:
  test("park returns already-completed future outcome immediately"):
    val failure = new IllegalStateException("boom")
    assertEquals(FutureAwait.park(future = Future.successful(42)), Success(42))
    assertEquals(FutureAwait.park(future = Future.failed[Int](failure)), Failure(failure))

  test("park throws InterruptedException and clears flag when caller is already interrupted"):
    val threw =
      try
        Thread.currentThread().interrupt()
        val _ = FutureAwait.park(future = Future.successful(42))
        false
      catch
        case _: InterruptedException =>
          assert(!Thread.currentThread().isInterrupted, "InterruptedException must clear interrupt status")
          true
      finally
        val _ = Thread.interrupted()
    assert(threw, "park must throw InterruptedException when caller is already interrupted")

  test("park throws InterruptedException when interrupted while waiting on pending future"):
    val pending     = Promise[Int]()
    val entering    = new CountDownLatch(1)
    val interrupted = new AtomicBoolean(false)
    val cleared     = new AtomicBoolean(false)
    val waiting     = new Thread(() =>
      entering.countDown()
      try
        val _ = FutureAwait.park(future = pending.future)
      catch
        case _: InterruptedException =>
          interrupted.set(true)
          cleared.set(!Thread.currentThread().isInterrupted)
    )
    waiting.setDaemon(true)
    waiting.start()
    try
      assert(entering.await(2, TimeUnit.SECONDS), "waiting thread must start")
      val deadline = 2.seconds.fromNow
      while waiting.getState != Thread.State.WAITING && deadline.hasTimeLeft() do Thread.onSpinWait()
      assertEquals(waiting.getState, Thread.State.WAITING)
      waiting.interrupt()
      waiting.join(2000)
      assert(!waiting.isAlive, "interrupted wait must finish promptly")
      assert(interrupted.get(), "park must throw InterruptedException")
      assert(cleared.get(), "InterruptedException must clear interrupt status")
    finally
      if waiting.isAlive then
        waiting.interrupt()
        waiting.join(2000)

  test("park delivers completion even when the completing thread is interrupted"):
    val promise   = Promise[Int]()
    val completed = new CountDownLatch(1)
    val worker    = new Thread(() =>
      try
        Thread.currentThread().interrupt()
        val _ = promise.success(42)
      finally
        val _ = Thread.interrupted()
        completed.countDown()
    )
    worker.setDaemon(true)
    worker.start()
    try
      assertEquals(FutureAwait.park(future = promise.future), Success(42))
      assert(completed.await(2, TimeUnit.SECONDS), "completing thread must finish")
    finally worker.join(2000)
