package com.worxbend.obs.websocket.client.transport.pekko

import com.worxbend.obs.websocket.client.transport.FutureAwait
import scala.concurrent.Future
import scala.util.{Failure, Success}

/** Blocks on backend futures while presenting the blocking `ObsTransport` seam. The calling (virtual) thread parks on
  * a one-shot queue fed by the completion callback, so a blocked wait is fully interruptible and the
  * `InterruptedException` propagates with no status loss. Pekko futures carry no cancel handle: an abandoned wait is
  * resolved when `abortConnection` fails the per-connection byte transport, which every timeout/interruption path in
  * [[PekkoTransport]] performs before joining. `scala.concurrent.Promise` boxes fatal throwables, including
  * `InterruptedException`, into `ExecutionException`. To keep interruption semantics, any `ExecutionException` with a
  * non-null cause is unwrapped to that cause, so a backend future that fails with its own `ExecutionException`
  * surfaces as its cause.
  */
private[pekko] object PekkoRunner:
  def await[A](future: => Future[A]): A =
    val outcome = FutureAwait.park(future = future)
    outcome match
      case Success(value) => value
      case Failure(error) =>
        throw error match
          case execution: java.util.concurrent.ExecutionException if execution.getCause ne null =>
            execution.getCause
          case other => other
