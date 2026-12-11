package com.worxbend.obs.websocket.client.reconnect

import scala.concurrent.duration.FiniteDuration

/** Injected timing makes backoff and stability deterministic in tests and interruptible in production.
  * `monotonicNanos` must use one monotonic nanosecond clock throughout a run; wall-clock time is unsuitable. Exceptions
  * thrown by these callbacks propagate out of `Reconnect.run` unchanged.
  */
final case class ReconnectTiming(
  nextJitter:     () => Double,
  sleep:          FiniteDuration => Unit,
  monotonicNanos: () => Long = () => System.nanoTime(),
)

object ReconnectTiming:
  /** Production timing: uniform jitter from a fresh java.util.Random per call, interruptible Ox sleep, System.nanoTime.
    */
  def live: ReconnectTiming =
    val random = new java.util.Random()
    ReconnectTiming(nextJitter = () => random.nextDouble(), sleep = duration => ox.sleep(duration))
