package com.worxbend.obs.websocket.client.transport

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import scala.concurrent.Promise
import scala.util.Success

class FutureAwaitSuite extends munit.FunSuite:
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
