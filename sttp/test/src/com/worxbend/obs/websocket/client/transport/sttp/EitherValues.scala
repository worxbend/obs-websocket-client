package com.worxbend.obs.websocket.client.transport.sttp

import munit.Assertions
import munit.Location

extension [E, A](either: Either[E, A])
  /** Returns the `Right` value, or fails the test with the `Left` so the cause shows in the report. */
  def rightValue(using Location): A =
    either.fold(error => Assertions.fail(message = s"expected Right, got Left($error)"), identity)

  /** Returns the `Left` value, or fails the test with the `Right` so the value shows in the report. */
  def leftValue(using Location): E =
    either.fold(identity, value => Assertions.fail(message = s"expected Left, got Right($value)"))
