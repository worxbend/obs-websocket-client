package com.worxbend.obs.websocket.client.util

import java.util.concurrent.atomic.AtomicReference
import ox.timeoutOption
import scala.concurrent.duration.FiniteDuration

/** A deadline-bounded take that never loses a value it already removed from its source. */
private[client] object TimedTake:
  /** Runs `take` for at most `timeout`. `None` means `take` did not complete; an interrupted take must leave its value
    * in the source. A take that completes as the deadline fires is still returned, so the removed value is not lost.
    */
  def within[A](timeout: FiniteDuration)(take: => A): Option[A] =
    // timeoutOption discards the take's result when the timer wins the race. Ox joins the losing fork before
    // timeoutOption returns, so a take that completed has published into this slot by then.
    val slot           = new AtomicReference(Option.empty[A])
    val withinDeadline = timeoutOption(timeout):
      val result = take
      slot.set(Some(result))
      result
    withinDeadline.orElse(slot.get())
