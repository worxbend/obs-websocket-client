package com.worxbend.obs.websocket.client.transport.fs2

import cats.effect.IO
import cats.effect.std.Dispatcher
import Fs2Runner.given
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import munit.FunSuite
import scala.concurrent.{Future, Promise}
import scala.util.Success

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
    val waiting               = new Thread(() =>
      Fs2Dispatcher.releaseInterruptedAllocation(
        pollPublished = () =>
          if polls.getAndIncrement() == 0 then
            firstPoll.countDown()
            None
          else Some(Success((dispatcher, release))),
        cancel = () => cancelGate.future,
      )
    )
    waiting.start()
    try
      assert(firstPoll.await(2, TimeUnit.SECONDS))
      assert(waiting.isAlive)
      assertDispatcherOpen(dispatcher)
      assert(cancelGate.success(()).isCompleted)
      waiting.join(2000)
      assert(!waiting.isAlive)
      assertDispatcherClosed(dispatcher)
    finally
      val _ = cancelGate.trySuccess(())
      waiting.interrupt()
      waiting.join(2000)

  test("an interrupted allocation with no published dispatcher waits for cancellation"):
    val _          = Thread.interrupted()
    val cancelGate = Promise[Unit]()
    val started    = new CountDownLatch(1)
    val waiting    = new Thread(() =>
      Fs2Dispatcher.releaseInterruptedAllocation(
        pollPublished = () => None,
        cancel        = () =>
          started.countDown()
          cancelGate.future,
      )
    )
    waiting.start()
    try
      assert(started.await(2, TimeUnit.SECONDS))
      assert(waiting.isAlive)
      assert(cancelGate.success(()).isCompleted)
      waiting.join(2000)
      assert(!waiting.isAlive)
    finally
      val _ = cancelGate.trySuccess(())
      waiting.interrupt()
      waiting.join(2000)

  private def assertDispatcherOpen(dispatcher: Dispatcher[IO]): Unit =
    dispatcher.unsafeRunAndForget(IO.unit)

  private def assertDispatcherClosed(dispatcher: Dispatcher[IO]): Unit =
    val closed = intercept[IllegalStateException]:
      dispatcher.unsafeRunAndForget(IO.unit)
    assertEquals(closed.getMessage, "Dispatcher already closed")
