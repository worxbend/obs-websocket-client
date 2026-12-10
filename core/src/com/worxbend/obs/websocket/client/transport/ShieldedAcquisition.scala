package com.worxbend.obs.websocket.client.transport

import com.worxbend.obs.websocket.client.ObsError
import java.util.concurrent.atomic.AtomicReference
import ox.{timeoutOption, uninterruptible}
import scala.concurrent.duration.FiniteDuration

/** Bounds a connection acquisition that must not be interrupted halfway, such as a backend handshake that keeps running
  * after its waiter is interrupted. The acquisition runs uninterruptibly, so it must register cleanup for anything it
  * acquires before it returns.
  */
private[client] object ShieldedAcquisition:
  /** Runs `acquire` uninterruptibly and waits at most `timeout` for it. A result that finished is kept even when the
    * deadline races it; only an acquisition that has not finished yields `Timeout("connection")`.
    */
  def within[A](timeout: FiniteDuration)(acquire: => Either[ObsError, A]): Either[ObsError, A] =
    // Ox 1.0.9 uninterruptible drops a returned Either when its joiner was interrupted, and timeoutOption then
    // substitutes a connection timeout. Publish the finished outcome so that race cannot discard it.
    val outcome        = new AtomicReference(Option.empty[Either[ObsError, A]])
    val withinDeadline = timeoutOption(timeout):
      uninterruptible:
        val result = acquire
        outcome.set(Some(result))
        result
    withinDeadline.orElse(outcome.get()).getOrElse(Left(ObsError.Timeout(operation = "connection")))
