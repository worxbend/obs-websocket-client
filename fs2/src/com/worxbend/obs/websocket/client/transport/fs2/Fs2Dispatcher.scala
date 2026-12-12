package com.worxbend.obs.websocket.client.transport.fs2

import cats.effect.IO
import cats.effect.std.Dispatcher
import com.worxbend.obs.websocket.client.transport.FutureAwait
import Fs2Runner.given
import ox.{uninterruptible, useInScope, ResourceScope}
import scala.concurrent.Future
import scala.util.{Success, Try}
import scala.util.control.NonFatal

/** Bridges the owned cats-effect dispatcher's `Resource` lifecycle into an Ox resource scope, including release of an
  * allocation that an interrupt raced.
  */
private[fs2] object Fs2Dispatcher:
  /** Allocates a parallel dispatcher whose release is registered in the enclosing scope. If the wait is interrupted, a
    * dispatcher published by the racing allocation is released, cancellation is awaited, and the
    * `InterruptedException` is rethrown with the interrupt flag restored (release failures are suppressed onto it).
    */
  def allocate()(using ResourceScope): Dispatcher[IO] =
    allocateWith(start = () => Dispatcher.parallel[IO].allocated.unsafeToFutureCancelable())

  /** [[allocate]] with a substitutable allocation starter, so tests can observe interrupted release suppression. */
  private[fs2] def allocateWith(
    start: () => (Future[(Dispatcher[IO], IO[Unit])], () => Future[Unit])
  )(using ResourceScope): Dispatcher[IO] =
    // Not unsafeRunSync: it is `unsafeRunTimed(...).get`. On InterruptedException that path cancels without waiting,
    // returns None, and the .get becomes NoSuchElementException with the interrupt flag cleared. A tuple already
    // queued is not dequeued, and cancelling the completed fiber does not run Resource.allocated's release.
    val (future, cancel) = start()
    val taken            =
      try FutureAwait.park(future = future)
      catch
        case interrupted: InterruptedException =>
          try releaseInterruptedAllocation(pollPublished = () => future.value, cancel = cancel)
          catch case NonFatal(error) => interrupted.addSuppressed(error)
          finally Thread.currentThread().interrupt()
          throw interrupted
    val (dispatcher, releaseDispatcher) = Fs2Runner.unwrap(outcome = taken)
    // Register only a release that was actually taken, before backend construction can fail. unsafeRunSync is safe
    // here: Ox runs scope finalizers uninterruptibly, so the interrupt hazard described in allocate cannot occur.
    useInScope(dispatcher)(_ => releaseDispatcher.unsafeRunSync())

  /** Cancel does not release a tuple that was already published. Run a taken release; otherwise wait until
    * cancellation finalizers finish, then release a tuple that won that race.
    */
  def releaseInterruptedAllocation(
    pollPublished: () => Option[Try[(Dispatcher[IO], IO[Unit])]],
    cancel:        () => Future[Unit],
  ): Unit =
    def publishedRelease(): Option[IO[Unit]] = pollPublished().collect { case Success((_, release)) => release }
    val cancellation                         = cancel()
    publishedRelease() match
      case Some(release) =>
        try awaitEffect(effect     = release)
        finally awaitFuture(future = cancellation)
      case None =>
        awaitFuture(future = cancellation)
        publishedRelease().foreach(release => awaitEffect(effect = release))

  private def awaitEffect(effect: IO[Unit]): Unit =
    val (future, _) = effect.unsafeToFutureCancelable()
    awaitFuture(future = future)

  private def awaitFuture(future: Future[Unit]): Unit =
    uninterruptible:
      Fs2Runner.unwrap(outcome = FutureAwait.park(future = future))
