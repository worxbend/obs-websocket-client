package com.worxbend.obs.websocket.client.examples

/** Unwraps expected successes in scripted test peers and keeps the error in the failure message. */
object TestResults:
  def orFail[E, A](result: Either[E, A], what: String): A =
    result.fold(error => throw new AssertionError(s"$what: $error"), identity)
