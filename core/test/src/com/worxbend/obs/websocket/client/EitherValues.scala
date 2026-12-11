package com.worxbend.obs.websocket.client

import munit.Assertions
import munit.Location

extension [E, A](result: Either[E, A])
  /** Returns the `Right` value, or fails the test with the `Left` so the cause shows in the report. */
  def rightValue(using Location): A =
    result.fold(error => Assertions.fail(message = s"expected Right, got Left($error)"), identity)
