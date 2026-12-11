package com.worxbend.obs.websocket.client.reconnect

import com.worxbend.obs.websocket.client.ObsError
import scala.concurrent.duration.*

/** A bounded retry budget for the explicitly selected reconnect entrypoint. Exponential backoff: `initialDelay`
  * doubles per retry, capped at `maxDelay`, with jitter of ±`jitterFraction` applied to each delay; the jittered delay
  * never exceeds `maxDelay`, so at the cap jitter only shortens it. The budget and delay progression reset only after
  * a generation callback lasts at least `resetAfter`. Construction is only through [[ReconnectPolicy.create]]; the
  * constructor is private.
  */
final class ReconnectPolicy private (
  val maxRetries:     Int,
  val initialDelay:   FiniteDuration,
  val maxDelay:       FiniteDuration,
  val jitterFraction: Double,
  val resetAfter:     FiniteDuration,
):
  private[client] def delay(retry: Int, sample: Double): Either[ObsError, FiniteDuration] =
    if !ReconnectPolicy.isUnitFraction(value = sample) then
      Left(ObsError.InvalidConfiguration(message = "Reconnect jitter sample must be finite and between zero and one"))
    else
      val exponential = (BigInt(initialDelay.toNanos) << math.min(retry, 63)).min(BigInt(maxDelay.toNanos))
      val factor      = BigDecimal(1.0 - jitterFraction) + BigDecimal(2.0 * jitterFraction) * BigDecimal(sample)
      val nanos       = (BigDecimal(exponential) * factor).toBigInt.min(BigInt(maxDelay.toNanos)).longValue
      Right(nanos.nanos)

  override def toString: String =
    s"ReconnectPolicy(maxRetries=$maxRetries, initialDelay=$initialDelay, maxDelay=$maxDelay, " +
      s"jitterFraction=$jitterFraction, resetAfter=$resetAfter)"

  /** Structural equality over all five parameters, consistent with [[toString]]. */
  override def equals(that: Any): Boolean = that match
    case other: ReconnectPolicy =>
      maxRetries == other.maxRetries && initialDelay == other.initialDelay && maxDelay == other.maxDelay &&
      java.lang.Double.compare(jitterFraction, other.jitterFraction) == 0 && resetAfter == other.resetAfter
    case _ => false

  override def hashCode: Int =
    java.util.Objects.hash(
      Int.box(maxRetries),
      initialDelay,
      maxDelay,
      Double.box(jitterFraction),
      resetAfter,
    )

object ReconnectPolicy:
  private val DefaultMaxRetries: Int              = 5
  private val DefaultInitialDelay: FiniteDuration = 250.millis
  private val DefaultMaxDelay: FiniteDuration     = 10.seconds
  private val DefaultJitterFraction: Double       = 0.2
  private val DefaultResetAfter: FiniteDuration   = 30.seconds

  /** WebSocket close codes that signal a transient server or network condition. */
  private val TransientCloseCodes: Set[Int] = Set(1001, 1006, 1011, 1012, 1013)

  /** The policy that [[create]] builds with every parameter left at its default. */
  val default: ReconnectPolicy = new ReconnectPolicy(
    maxRetries     = DefaultMaxRetries,
    initialDelay   = DefaultInitialDelay,
    maxDelay       = DefaultMaxDelay,
    jitterFraction = DefaultJitterFraction,
    resetAfter     = DefaultResetAfter,
  )

  /** The only way in. Validates: nonnegative `maxRetries`, positive `initialDelay` with `maxDelay` covering it, and a
    * finite `jitterFraction` between zero and one, and nonnegative `resetAfter`. Defaults: 5 retries, 250 ms initial
    * delay, 10 s cap, 0.2 jitter, and 30 s of callback lifetime before resetting the budget/backoff. `resetAfter =
    * Duration.Zero` explicitly opts into the legacy reset-on-every-callback behavior.
    */
  def create(
    maxRetries:     Int = DefaultMaxRetries,
    initialDelay:   FiniteDuration = DefaultInitialDelay,
    maxDelay:       FiniteDuration = DefaultMaxDelay,
    jitterFraction: Double = DefaultJitterFraction,
    resetAfter:     FiniteDuration = DefaultResetAfter,
  ): Either[ObsError, ReconnectPolicy] =
    if maxRetries < 0 then Left(ObsError.InvalidConfiguration(message = "Reconnect retry count must be nonnegative"))
    else if initialDelay <= Duration.Zero || maxDelay < initialDelay then
      Left(
        ObsError.InvalidConfiguration(message =
          "Reconnect delays must be positive and maximum must cover initial delay"
        )
      )
    else if !isUnitFraction(value = jitterFraction) then
      Left(ObsError.InvalidConfiguration(message = "Reconnect jitter fraction must be finite and between zero and one"))
    else if resetAfter < Duration.Zero then
      Left(ObsError.InvalidConfiguration(message = "Reconnect stability duration must be nonnegative"))
    else
      Right(
        new ReconnectPolicy(
          maxRetries     = maxRetries,
          initialDelay   = initialDelay,
          maxDelay       = maxDelay,
          jitterFraction = jitterFraction,
          resetAfter     = resetAfter,
        )
      )

  /** A finite value in the closed unit interval [0, 1]. */
  private def isUnitFraction(value: Double): Boolean = value.isFinite && value >= 0.0 && value <= 1.0

  /** Only genuinely transient failures retry: a transport failure without a close code, a transient close code (1001,
    * 1006, 1011, 1012, 1013), or a local timeout. Deterministic conditions — `MessageTooLarge`, `UnsupportedMessage`,
    * `InvalidConfiguration`, `InternalError`, malformed payloads, authentication and protocol failures — recur
    * identically after reconnect and therefore never retry. The terminal OBS close codes (1000, 4009, 4010, 4011) never
    * retry either.
    */
  def isRetryable(error: ObsError): Boolean = error match
    case ObsError.Transport(_, None)       => true
    case ObsError.Transport(_, Some(code)) => TransientCloseCodes.contains(code)
    case ObsError.Timeout(_)               => true
    case _                                 => false

  /** Binary-compatibility shim for 0.3.0; use [[isRetryable]]. */
  private[client] def retryable(error: ObsError): Boolean = isRetryable(error = error)
