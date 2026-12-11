package com.worxbend.obs.websocket.client.transport.zio

import _root_.zio.{Runtime, Task, Unsafe}
import java.util.concurrent.{ExecutionException, LinkedBlockingQueue}
import scala.concurrent.ExecutionContext
import scala.util.{Failure, Success, Try}
import scala.util.control.ControlThrowable

/** Runs backend effects on the shared default ZIO runtime while presenting the blocking `ObsTransport` seam. Each
  * effect runs to a `CancelableFuture`; the calling (virtual) thread parks on a one-shot queue fed by the completion
  * callback, so a blocked wait is fully interruptible: interruption requests cancellation of the underlying ZIO fiber
  * asynchronously and rethrows the `InterruptedException` immediately, with no status loss and without awaiting the
  * fiber's exit. An effect that ignores interruption keeps running until the transport's `abortConnection` unblocks
  * it. Ox `fork`/`timeoutOption` supervision therefore composes with
  * every transport operation exactly as it does for the sync backends. `scala.concurrent.Promise` boxes every `Error`,
  * `InterruptedException` and `ControlThrowable` into `ExecutionException`, so exactly those causes are unboxed; an
  * effect's own `ExecutionException` with any other cause keeps its identity.
  */
private[zio] object ZioRunner:
  private val runtime: Runtime[Any] = Runtime.default

  def await[A](effect: Task[A]): A =
    Unsafe.unsafely:
      val future     = runtime.unsafe.runToFuture(effect)
      val completion = new LinkedBlockingQueue[Try[A]]()
      val _          = future.onComplete(result => completion.put(result))(using ExecutionContext.parasitic)
      val outcome    =
        try completion.take()
        catch
          case interrupted: InterruptedException =>
            val _ = future.cancel() // async request; Exit deliberately not awaited
            throw interrupted
      completed(outcome)

  private[zio] def completed[A](outcome: Try[A]): A = outcome match
    case Success(value)                                                                       => value
    case Failure(execution: ExecutionException) if boxedByPromise(cause = execution.getCause) =>
      throw execution.getCause
    case Failure(error) => throw error

  /** Mirrors `scala.concurrent.impl.Promise.resolve`, which wraps exactly these throwables. A null cause is never boxed.
    */
  private def boxedByPromise(cause: Throwable | Null): Boolean = cause match
    case _: Error | _: InterruptedException | _: ControlThrowable => true
    case _                                                        => false
