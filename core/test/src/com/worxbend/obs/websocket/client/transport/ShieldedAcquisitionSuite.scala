package com.worxbend.obs.websocket.client.transport

import com.worxbend.obs.websocket.client.ObsError
import munit.FunSuite
import scala.concurrent.duration.*

class ShieldedAcquisitionSuite extends FunSuite:
  test("returns the acquisition result that finishes within the deadline"):
    assertEquals(ShieldedAcquisition.within(timeout = 1.second)(acquire = Right(42)), Right(42))

  test("returns an acquisition failure unchanged"):
    val failure = ObsError.Transport(message = "WebSocket connection failed")
    assertEquals(ShieldedAcquisition.within[Int](timeout = 1.second)(acquire = Left(failure)), Left(failure))

  test("keeps a result that finishes after the deadline because acquisition is not interrupted"):
    val result = ShieldedAcquisition.within(timeout = 10.millis):
      Thread.sleep(100)
      Right("acquired")
    assertEquals(result, Right("acquired"))
