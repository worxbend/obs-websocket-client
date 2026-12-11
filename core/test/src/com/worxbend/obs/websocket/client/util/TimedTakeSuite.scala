package com.worxbend.obs.websocket.client.util

import munit.FunSuite
import scala.concurrent.duration.*

class TimedTakeSuite extends FunSuite:
  test("returns a take that completes within the deadline"):
    assertEquals(TimedTake.within(timeout = 1.second)(take = 42), Some(42))

  test("returns None when the take is interrupted at the deadline"):
    assertEquals(TimedTake.within(timeout = 10.millis)(take = Thread.sleep(10000)), None)

  test("keeps a take that completes after the deadline fired"):
    // Spinning ignores interruption, so the take always finishes after the timer won the race.
    val result = TimedTake.within(timeout = 10.millis):
      val until = System.nanoTime() + 100.millis.toNanos
      while System.nanoTime() < until do Thread.onSpinWait()
      "taken"
    assertEquals(result, Some("taken"))
