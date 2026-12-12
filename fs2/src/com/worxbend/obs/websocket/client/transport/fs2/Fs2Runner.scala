package com.worxbend.obs.websocket.client.transport.fs2

import cats.effect.IO
import cats.effect.unsafe.IORuntime
import com.worxbend.obs.websocket.client.transport.FutureAwait
import java.util.concurrent.ExecutionException
import scala.util.{Failure, Success, Try}
import scala.util.control.ControlThrowable

/** Runs backend effects on the shared global cats-effect runtime while presenting the blocking `ObsTransport` seam.
  * cats-effect's cancelable future publishes success, error, and independent cancellation, including completion of
  * cancellation finalizers. The calling (virtual) thread parks on an interruptible one-shot queue; waiter interruption
  * requests native fiber cancellation without waiting for foreign finalizers and propagates `InterruptedException`.
  * Ordinary failures travel inside `attempt` to preserve their identity (even a caller-supplied `ExecutionException`).
  * Fatal runtime failures bypass `attempt`; only that outer future failure channel needs Promise fatal unboxing.
  * A foreign effect interrupted mid-flight completes on cats-effect worker threads that Ox scope joins cannot await,
  * mirroring the ZIO module's teardown characteristics.
  */
private[fs2] object Fs2Runner:
  given IORuntime = IORuntime.global

  def await[A](effect: IO[A]): A =
    val (future, cancel) = effect.attempt.unsafeToFutureCancelable()
    val outcome          =
      try FutureAwait.park(future = future)
      catch
        case interrupted: InterruptedException =>
          val _ = cancel()
          throw interrupted
    completed(outcome = outcome)

  def completed[A](outcome: Try[Either[Throwable, A]]): A = unwrap(outcome = outcome) match
    case Right(value) => value
    case Left(error)  => throw error

  /** Returns a successful value or rethrows the failure, unboxing a fatal cause that Promise wrapped in an
    * `ExecutionException`.
    */
  def unwrap[A](outcome: Try[A]): A = outcome match
    case Success(value) => value
    case Failure(error) => throw boxedFatal(error = error).getOrElse(error)

  /** The fatal cause Promise wrapped in an `ExecutionException`, if any. Mirrors `scala.concurrent.impl.Promise.resolve`.
    */
  private def boxedFatal(error: Throwable): Option[Throwable] = error match
    case execution: ExecutionException => Option(execution.getCause).filter(boxedByPromise)
    case _                             => None

  private def boxedByPromise(cause: Throwable): Boolean = cause match
    case _: Error | _: InterruptedException | _: ControlThrowable => true
    case _                                                        => false
