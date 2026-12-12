package com.worxbend.obs.websocket.client.examples

import com.worxbend.obs.websocket.client.{Next, ObsError, OverflowPolicy}
import com.worxbend.obs.websocket.client.util.Defect
import com.worxbend.obs.websocket.client.protocol.Event
import com.worxbend.obs.websocket.client.protocol.events.ExitStarted
import java.util.concurrent.atomic.AtomicReference
import ox.*
import ox.channels.{Channel, ChannelClosed}
import scala.annotation.tailrec
import scala.util.control.NonFatal

/** Example-local observation policy, not a second session API. The control reader never runs requests or user
  * reporting. A single scoped worker owns both; pending state lines and snapshot triggers are bounded/coalesced.
  */
private[examples] object StudioObservation:
  enum SnapshotKind:
    case Baseline, Transition, Recovery

  trait Source:
    def withEvents[A](use: (() => Next[Event]) => A): Either[ObsError, A]
    def snapshot(kind: SnapshotKind): Either[ObsError, Vector[String]]

  /** What the monitor reports per event and which events request a health snapshot. */
  trait Policy:
    /** One operator-log line per event; `None` means the event needs no line. */
    def describe(event: Event): Option[String]

    /** Whether the event requests a coalesced health snapshot after its batch. */
    def triggersSnapshot(event: Event): Boolean

  private enum Phase:
    case Refreshing, Observing

  final private case class Pending(
    events:          Vector[Event] = Vector.empty,
    coalesced:       Long = 0L,
    healthRequested: Boolean = false,
    phase:           Phase,
    goodbye:         Option[String] = None,
  ):
    def add(event: Event, capacity: Int, policy: Policy): Pending =
      // A state change can follow the stream read while the recording read is still pending.
      // Keep one invalidation, not a replayable history, across the multi-request refresh.
      if phase == Phase.Refreshing then copy(healthRequested = true)
      else
        val requestHealth = healthRequested || policy.triggersSnapshot(event)
        if events.size < capacity then copy(events = events :+ event, healthRequested = requestHealth)
        else
          // Replace the oldest state of the same kind, retaining the chronological order of retained lines.
          // The sticky health trigger survives replacement of the event that originally requested it.
          val index = events.indexWhere(_.eventType == event.eventType)
          val kept  = if index >= 0 then events.patch(index, Nil, 1) else events.tail
          copy(events = kept :+ event, coalesced = coalesced + 1, healthRequested = requestHealth)

  final private class Mailbox(capacity: Int, initialPhase: Phase, policy: Policy):
    private val pending = new AtomicReference(Pending(phase = initialPhase))
    private val wake    = Channel.buffered[Unit](1)

    def offer(event: Event): Unit =
      pending.updateAndGet(_.add(event = event, capacity = capacity, policy = policy)).discard
      wake.trySendOrClosed(()).discard

    def refreshed(): Unit =
      // Discard replayable state but retain invalidation from events during these non-atomic reads.
      // A coalesced follow-up reconciles changes that arrived after one of the snapshot responses.
      pending.updateAndGet(_.copy(
        events    = Vector.empty,
        coalesced = 0L,
        phase     = Phase.Observing,
      )).discard

    def finish(goodbye: Option[String]): Unit =
      pending.updateAndGet(_.copy(goodbye = goodbye)).discard
      wake.doneOrClosed().discard

    def take(): Option[Pending] = wake.receiveOrClosed() match
      case _: ChannelClosed => None
      case () => Some(pending.getAndUpdate(_.copy(events = Vector.empty, coalesced = 0L, healthRequested = false)))

    def goodbye: Option[String] = pending.get().goodbye

  /** Only [[OverflowPolicy.SubscriptionOverflow]] is recovered from. The recovery budget is cumulative for this
    * monitor invocation: repeated overflow cannot become an endless resubscribe/request loop. No time-based
    * application refresh or retry task is installed.
    */
  def run(
    source:  Source,
    report:  String => Unit,
    options: MonitorOptions,
    policy:  Policy,
  ): Either[ObsError, Unit] =
    options.validate.flatMap: _ =>
      try
        @tailrec
        def loop(recoveries: Int): Either[ObsError, Unit] =
          source
            .withEvents(read =>
              observe(
                read       = read,
                source     = source,
                report     = report,
                options    = options,
                policy     = policy,
                recoveries = recoveries,
              )
            )
            .flatten match
            case Left(OverflowPolicy.SubscriptionOverflow) if recoveries < options.maxOverflowRecoveries =>
              loop(recoveries = recoveries + 1)
            case terminal => terminal
        loop(recoveries = 0)
      catch
        case NonFatal(cause) =>
          Left(ObsError.InternalError(message = s"Studio monitor worker failed: ${Defect.describe(cause = cause)}"))

  private def observe(
    read:       () => Next[Event],
    source:     Source,
    report:     String => Unit,
    options:    MonitorOptions,
    policy:     Policy,
    recoveries: Int,
  ): Either[ObsError, Unit] = supervised:
    val (kind, initialPhase) =
      if recoveries > 0 then (SnapshotKind.Recovery, Phase.Refreshing) else (SnapshotKind.Baseline, Phase.Observing)
    val mailbox    = new Mailbox(capacity = options.pendingCapacity, initialPhase = initialPhase, policy = policy)
    val generation = new Generation(
      source     = source,
      report     = report,
      policy     = policy,
      mailbox    = mailbox,
      kind       = kind,
      recoveries = recoveries,
    )
    val terminal = Channel.buffered[Next[Event]](2)
    val worker   = fork:
      val result = generation.work()
      result.left.foreach(error => terminal.send(Next.Failed(error = error)))
      result
    forkDiscard:
      terminal.send(drain(read = read, mailbox = mailbox))
    terminal.receive() match
      case Next.Failed(error) => Left(error) // scope cancellation discards this generation's pending work
      case end                =>
        mailbox.finish(goodbye = goodbye(end = end, policy = policy))
        timeoutOption(options.shutdownTimeout)(worker.join())
          .getOrElse(Left(ObsError.Timeout(operation = "studio monitor shutdown")))

  /** The farewell line for the event that ended the stream, if it has one. */
  private def goodbye(end: Next[Event], policy: Policy): Option[String] = end match
    case Next.Item(event) => policy.describe(event = event)
    case _                => None

  @tailrec
  private def drain(read: () => Next[Event], mailbox: Mailbox): Next[Event] =
    read() match
      case item @ Next.Item(_: ExitStarted) => item
      case Next.Item(event)                 =>
        mailbox.offer(event = event)
        drain(read          = read, mailbox = mailbox)
      case end => end

  /** One subscription generation: the scoped worker that reports its snapshots and drained batches. */
  final private class Generation(
    source:     Source,
    report:     String => Unit,
    policy:     Policy,
    mailbox:    Mailbox,
    kind:       SnapshotKind,
    recoveries: Int,
  ):
    private val recovering = kind == SnapshotKind.Recovery

    def work(): Either[ObsError, Unit] =
      if recovering then report(s"monitor event overflow: authoritative refresh (recovery $recoveries)")
      source.snapshot(kind = kind) match
        case Left(error) if recovering => Left(error)
        case initial                   =>
          if recovering then mailbox.refreshed()
          reportSnapshot(snapshot = initial, report = report)
          val result = reportUntilClosed()
          if result.isRight then mailbox.goodbye.foreach(report)
          result

    /** Report drained batches until the mailbox closes; the first failed authoritative read is terminal. */
    @tailrec
    private def reportUntilClosed(): Either[ObsError, Unit] =
      mailbox.take() match
        case None        => Right(())
        case Some(batch) =>
          reportBatch(batch = batch) match
            case Right(()) => reportUntilClosed()
            case failed    => failed

    /** A recovering generation is authoritative: buffered events only invalidate, they never report as state. */
    private def reportBatch(batch: Pending): Either[ObsError, Unit] =
      if batch.coalesced > 0 then report(s"monitor coalesced ${batch.coalesced} pending state events")
      if recovering && (batch.events.nonEmpty || batch.healthRequested) then
        // OBS has no event/snapshot revision boundary. After a gap, even an event still buffered in the new
        // subscription may predate the refresh. Treat it only as invalidation, never fold/report it as current state.
        source.snapshot(kind = SnapshotKind.Recovery).map(_.foreach(report))
      else
        batch.events.foreach(event => policy.describe(event).foreach(report))
        if batch.healthRequested then
          reportSnapshot(snapshot = source.snapshot(kind = SnapshotKind.Transition), report = report)
        Right(())

  private def reportSnapshot(snapshot: Either[ObsError, Vector[String]], report: String => Unit): Unit = snapshot match
    case Right(lines) => lines.foreach(report)
    case Left(error)  => report(s"stream status unavailable: $error")
