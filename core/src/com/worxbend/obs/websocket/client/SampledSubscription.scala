package com.worxbend.obs.websocket.client

import com.worxbend.obs.websocket.client.protocol.Event
import com.worxbend.obs.websocket.client.util.{Defect, TimedTake}
import ox.*
import ox.channels.{Channel, ChannelClosed}
import ox.flow.Flow
import scala.concurrent.duration.*
import scala.annotation.tailrec
import scala.util.control.NonFatal
import java.util.concurrent.atomic.AtomicLong

/** A bounded stream of latest-value windows. Intermediate windows may be replaced if the consumer is slow. A defect
  * thrown by the key function terminates the stream with `Next.Failed(ObsError.InternalError)` naming the exception's
  * class; its message is never included.
  */
final class SampledSubscription[K] private[client] (
  channel: Channel[EventWindow[K]],
  drops:   AtomicLong,
  source:  ObsSubscription,
):
  /** `Next.Ended` means clean end-of-stream; a terminal source failure or a key-function defect surfaces as
    * `Next.Failed` with its concrete `ObsError`.
    */
  def next(): Next[EventWindow[K]] = channel.receiveOrClosed() match
    case ChannelClosed.Error(error: SessionTerminated) => Next.Failed(error = error.error)
    case _: ChannelClosed                              => Next.Ended
    case window: EventWindow[K]                        => Next.Item(value = window)

  /** Clean closure completes silently; a concrete failure is emitted once before completion. */
  def flow: Flow[Either[ObsError, EventWindow[K]]] = Next.drain(() => next())

  /** Total windows replaced before the consumer read them, retained after the stream ends. */
  def droppedWindows: Long = drops.get()

  /** Total explicit policy drops on the underlying source subscription. */
  def droppedEvents: Long = source.droppedEvents

private[client] object SampledSubscription:
  def use[K, A](source: ObsSubscription, interval: FiniteDuration, maxKeys: Int, nanoTime: () => Long)(
    key: Event => K
  )(consume: SampledSubscription[K] => A): Either[ObsError, A] =
    if interval <= Duration.Zero || maxKeys <= 0 then
      Left(ObsError.InvalidConfiguration(message = "Sampling interval and key limit must be positive"))
    else
      val channel = Channel.buffered[EventWindow[K]](1)
      val dropped = new AtomicLong(0L)
      // The interrupted sampler leaves the channel open; completing it once the scope has joined ends a stream that
      // escaped `consume` instead of leaving its reader blocked forever. A terminal state already set is kept.
      Right(
        try
          supervised:
            forkDiscard(
              new Sampler(source = source, interval = interval, maxKeys = maxKeys, nanoTime = nanoTime, key = key)
                .run(output = channel, dropped = dropped)
            )
            consume(new SampledSubscription(channel = channel, drops = dropped, source = source))
        finally channel.doneOrClosed().discard
      )

  /** Holds the inputs fixed for one sampling run so the window loop passes only what changes per step. */
  final private class Sampler[K](
    source:   ObsSubscription,
    interval: FiniteDuration,
    maxKeys:  Int,
    nanoTime: () => Long,
    key:      Event => K,
  ):
    def run(output: Channel[EventWindow[K]], dropped: AtomicLong): Unit =
      @tailrec
      def loop(): Unit =
        checkInterrupt()
        val deadline = nanoTime() + interval.toNanos
        collectWindow(deadline = deadline) match
          case Next.Item(window) =>
            publishWindow(window = window, output = output, dropped = dropped)
            loop()
          case Next.Failed(error) => output.errorOrClosed(new SessionTerminated(error = error)).discard
          case Next.Ended         => output.doneOrClosed().discard
      loop()

    /** A terminal source result discards the partial window, preserving immediate stream termination. */
    private def collectWindow(deadline: Long): Next[EventWindow[K]] =
      val window = new WindowBuilder[K](maxKeys = maxKeys)
      @tailrec
      def collect(): Next[EventWindow[K]] =
        val remaining = deadline - nanoTime()
        val event = if remaining <= 0 then None else TimedTake.within(timeout = remaining.nanos)(take = source.next())
        event match
          case Some(Next.Item(value)) =>
            addEvent(window = window, value = value) match
              case Right(_)    => collect()
              case Left(error) => Next.Failed(error = error)
          case Some(Next.Failed(error)) => Next.Failed(error = error)
          case Some(Next.Ended)         => Next.Ended
          case None                     => Next.Item(value = window.result())
      collect()

    /** Contain key-function defects without swallowing interruption or terminating the owning scope. */
    private def addEvent(window: WindowBuilder[K], value: Event): Either[ObsError, Unit] =
      try Right(window.add(key = key(value), event = value))
      catch
        case NonFatal(cause) =>
          Left(ObsError.InternalError(message = s"Sampling key function failed: ${Defect.describe(cause = cause)}"))

  private def publishWindow[K](window: EventWindow[K], output: Channel[EventWindow[K]], dropped: AtomicLong): Unit =
    if window.values.nonEmpty then
      val lost = offerLatest(
        offer  = () => output.trySend(window),
        remove = () => output.tryReceive(),
        // trySend may return false while this one-slot buffer is empty. send commits that retry.
        commit = () => output.send(window),
      )
      if lost > 0L then dropped.addAndGet(lost).discard

  private val MaxOfferAttempts: Int = 2

  /** Counts a window only when it is not left queued. A real removal frees the slot, so `commit` publishes into it.
    * When both non-blocking offers fail and nothing is removable, the window is counted as dropped and not published.
    * On a source that then goes quiet, the consumer sees nothing newer than the previous window until the next
    * non-empty interval.
    */
  private[client] def offerLatest(offer: () => Boolean, remove: () => Option[?], commit: () => Unit): Long =
    @tailrec
    def attempt(remaining: Int): Long =
      if offer() then 0L
      else
        remove() match
          case Some(_) =>
            commit()
            1L
          case None => if remaining > 1 then attempt(remaining = remaining - 1) else 1L
    attempt(remaining = MaxOfferAttempts)
