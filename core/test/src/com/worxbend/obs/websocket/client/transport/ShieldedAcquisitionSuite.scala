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

  test("keeps a failure that finishes after the deadline"):
    val failure = ObsError.Transport(message = "WebSocket connection failed")
    val result  = ShieldedAcquisition.within[Int](timeout = 10.millis):
      Thread.sleep(100)
      Left(failure)
    assertEquals(result, Left(failure))

  test("propagates a defect thrown before the deadline raw"):
    val defect = intercept[IllegalStateException]:
      ShieldedAcquisition.within[Int](timeout = 1.second)(acquire = throw new IllegalStateException("early defect"))
    assertEquals(defect.getMessage, "early defect")

  test("reports a defect thrown after the deadline as a connection timeout"):
    val result = ShieldedAcquisition.within[Int](timeout = 10.millis):
      Thread.sleep(100)
      throw new IllegalStateException("late defect")
    assertEquals(result, Left(ObsError.Timeout(operation = "connection")))
