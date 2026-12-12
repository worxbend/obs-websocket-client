package com.worxbend.obs.websocket.client

import com.worxbend.obs.websocket.client.protocol.*
import munit.FunSuite
import ox.channels.Channel
import scala.concurrent.duration.*
import java.util.concurrent.atomic.AtomicLong

class ObservationSuite extends FunSuite:
  private def event(index: Int): Event =
    UnknownEvent(
      eventType = "Telemetry",
      eventData = JsonObject(fields = Map("index" -> JsonValue.Num(value = BigDecimal(index)))),
    )

  private val second = 1.second.toNanos

  /** Returns `times` one call at a time, then `afterwards`. The channel signals the first call past the script, which
    * the sampler makes only after it published the last scripted window.
    */
  private def scriptedClock(times: Vector[Long], afterwards: Long): (() => Long, Channel[Unit]) =
    val published = Channel.buffered[Unit](1)
    val calls     = new java.util.concurrent.atomic.AtomicInteger(0)
    val clock     = () =>
      val index = calls.getAndIncrement()
      if index == times.size then published.send(())
      times.lift(index).getOrElse(afterwards)
    (clock, published)

  test("diagnostic outcomes omit server comments and preserve rejection codes"):
    assertEquals(DiagnosticOutcome.from(result = Right(())), DiagnosticOutcome.Succeeded)
    val error = ObsError.RequestRejected(requestType = "Read", requestId = "id", code = 207, comment = Some("secret"))
    assertEquals(DiagnosticOutcome.from(result = Left(error)), DiagnosticOutcome.Rejected(code = 207))
    assert(!DiagnosticOutcome.from(result = Left(error)).toString.contains("secret"))
    assertEquals(DiagnosticOutcome.from(result = Left(ObsError.Closed)), DiagnosticOutcome.Failed)

  test("diagnostic registry drops newest on overflow and retains terminal loss counts"):
    val channel    = Channel.buffered[SessionDiagnostic](1)
    val diagnostic = SessionDiagnostic.StateChanged(state = ConnectionState.Ready)
    val dropped    = new java.util.concurrent.atomic.AtomicLong(0L)
    val registry   = DiagnosticRegistry(entries = Map("id" -> DiagnosticEntry(channel = channel, dropped = dropped)))
    registry.publish(event = diagnostic)
    registry.publish(event = diagnostic)
    assertEquals(dropped.get(), 1L)
    channel.done()
    registry.publish(event = diagnostic)
    assertEquals(dropped.get(), 1L)
    registry.close()

  test("diagnostic next and flow expose terminal completion"):
    val channel    = Channel.buffered[SessionDiagnostic](1)
    val diagnostic = SessionDiagnostic.StateChanged(state = ConnectionState.Ready)
    channel.send(diagnostic)
    channel.done()
    val subscription = new ObsDiagnosticsSubscription(channel = channel, losses = () => 3L)
    assertEquals(subscription.flow.runToList(), List(Right(diagnostic)))
    assertEquals(subscription.droppedDiagnostics, 3L)

  test("diagnostic next is tri-state: item, then ended, failed or closed-as-ended"):
    val diagnostic = SessionDiagnostic.StateChanged(state = ConnectionState.Ready)
    val clean      = Channel.buffered[SessionDiagnostic](1)
    clean.send(diagnostic)
    clean.done()
    val subscription = new ObsDiagnosticsSubscription(channel = clean, losses = () => 0L)
    assertEquals(subscription.next(), Next.Item(value = diagnostic))
    assertEquals(subscription.next(), Next.Ended)
    val failed = Channel.buffered[SessionDiagnostic](1)
    failed.error(new SessionTerminated(error = ObsError.Overflow(resource = "diagnostics")))
    assertEquals(
      new ObsDiagnosticsSubscription(channel = failed, losses = () => 0L).next(),
      Next.Failed(error = ObsError.Overflow(resource = "diagnostics")),
    )
    val closed = Channel.buffered[SessionDiagnostic](1)
    closed.error(new SessionTerminated(error = ObsError.Closed))
    assertEquals(new ObsDiagnosticsSubscription(channel = closed, losses = () => 0L).next(), Next.Ended)

  test("typed selectors filter on caller and terminal error terminates flow"):
    val channel = Channel.buffered[Event](2)
    channel.send(event(index = 1))
    channel.send(event(index = 2))
    channel.done()
    val selector =
      EventSelector[Event]("Telemetry")(value =>
        if value.eventData.int(name = "index").contains(2) then Some(value) else None
      )
    val subscription =
      new TypedObsSubscription(source = new ObsSubscription(channel = channel, losses = () => 4L), selector = selector)
    assertEquals(subscription.flow.runToList(), List(Right(event(index = 2))))
    assertEquals(subscription.droppedEvents, 4L)

  test("coalescing bounds key cardinality and accounts overwritten and evicted values"):
    val builder   = new WindowBuilder[String](maxKeys = 2)
    builder.add(key = "one", event   = event(index = 1))
    builder.add(key = "two", event   = event(index = 2))
    builder.add(key = "one", event   = event(index = 3))
    builder.add(key = "three", event = event(index = 4))
    val window    = builder.result()
    assertEquals(window.values, Vector("one" -> event(index = 3), "three" -> event(index = 4)))
    assertEquals(window.coalesced, 1L)
    assertEquals(window.evicted, 1L)
    assertEquals(EventWindow[String](), EventWindow(values = Vector.empty, coalesced = 0L, evicted = 0L))

  test("sampled subscriptions share terminal and loss accounting across next and flow"):
    val source  = new ObsSubscription(channel = Channel.buffered[Event](1), losses = () => 5L)
    val output  = Channel.buffered[EventWindow[String]](1)
    val sampled = new SampledSubscription(channel = output, drops = new AtomicLong(7L), source = source)
    output.send(EventWindow(values = Vector("key" -> event(index = 1))))
    output.done()
    assertEquals(sampled.flow.runToList(), List(Right(EventWindow(values = Vector("key" -> event(index = 1))))))
    assertEquals(sampled.droppedWindows, 7L)
    assertEquals(sampled.droppedEvents, 5L)
    val failed = Channel.buffered[EventWindow[String]](1)
    failed.error(new SessionTerminated(error = ObsError.Overflow(resource = "test")))
    assertEquals(
      new SampledSubscription(channel = failed, drops = new AtomicLong(0L), source = source).next(),
      Next.Failed(error = ObsError.Overflow(resource = "test")),
    )

  test("latest-value sampling rejects invalid bounds and preserves source errors"):
    val source        = Channel.buffered[Event](2)
    val subscription  = new ObsSubscription(channel = source, losses = () => 0L)
    val invalidBounds =
      Left(ObsError.InvalidConfiguration(message = "Sampling interval and key limit must be positive"))
    assertEquals(
      subscription.withLatestBy(interval = Duration.Zero, maxKeys = 1)(key = _.eventType)(_ => ()),
      invalidBounds,
    )
    assertEquals(subscription.withLatestBy(interval = 1.second, maxKeys = 0)(key = _.eventType)(_ => ()), invalidBounds)
    source.error(new SessionTerminated(error = ObsError.Overflow(resource = "source")))
    assertEquals(
      subscription.withLatestBy(interval = 1.second, maxKeys = 2)(key = _.eventType)(use = _.next()),
      Right(Next.Failed(error = ObsError.Overflow(resource = "source"))),
    )

  test("latest-value sampling completes cleanly when the source ends"):
    val source = Channel.buffered[Event](1)
    source.done()
    val subscription = new ObsSubscription(channel = source, losses = () => 0L)
    assertEquals(
      subscription.withLatestBy(interval = 20.millis, maxKeys = 1)(key = _.eventType)(use = _.next()),
      Right(Next.Ended),
    )

  test("a sampled subscription that escapes its scope ends instead of blocking"):
    val source       = Channel.buffered[Event](1)
    val subscription = new ObsSubscription(channel = source, losses = () => 0L)
    val escaped      = subscription.withLatestBy(interval = 1.second, maxKeys = 1)(key = _.eventType)(use = identity)
    assertEquals(escaped.map(sampled => ox.timeout(2.seconds)(sampled.next())), Right(Next.Ended))

  for (label, defect) <- Vector(
                           "with a message"    -> new IllegalStateException("key defect"),
                           "without a message" -> new IllegalStateException(),
                         )
  do
    test(s"a throwing sampling key function $label fails the stream with a redacted InternalError and keeps the scope"):
      val source = Channel.buffered[Event](2)
      source.send(event(index = 1))
      val subscription             = new ObsSubscription(channel = source, losses = () => 0L)
      val failing: Event => String = _ => throw defect
      val result = subscription.withLatestBy(interval = 1.second, maxKeys = 2)(key = failing): sampled =>
        sampled.flow.runToList()
      val expected: Either[ObsError, List[Either[ObsError, EventWindow[String]]]] =
        Right(List(Left(ObsError.InternalError(message =
          "Sampling key function failed: java.lang.IllegalStateException"
        ))))
      assertEquals(result, expected)
      assert(!result.toString.contains("key defect"))

  test("latest-value sampling emits a bounded window within a scope"):
    val source = Channel.buffered[Event](3)
    source.send(event(index = 1))
    source.send(event(index = 2))
    val (clock, _) = scriptedClock(
      times = Vector(
        0L,    // window deadline: 1 s
        0L,    // before taking event 1
        0L,    // before taking event 2
        second, // deadline reached: publish the window
      ),
      afterwards = second,
    )
    val subscription = new ObsSubscription(channel = source, losses = () => 0L, nanoTime = clock)
    val result       = subscription.withLatestBy(interval = 1.second, maxKeys = 1)(key = _.eventType): sampled =>
      val window = sampled.next() match
        case Next.Item(window) => window
        case other             => fail(s"Expected a window, got $other")
      assertEquals(window.values, Vector("Telemetry" -> event(index = 2)))
      assertEquals(window.coalesced, 1L)
    assertEquals(result, Right(()))

  test("an open sampling slot queues the window and does not count a drop"):
    var removed = false
    val lost    = SampledSubscription.offerLatest(
      offer  = () => true,
      remove = () =>
        removed = true; None
      ,
      commit = () => fail("open slot must not commit a second copy"),
    )
    assertEquals(lost, 0L)
    assert(!removed)

  test("a contended offer that then queues does not count a dropped window"):
    val offers  = Iterator(false, true)
    var removes = 0
    val lost    = SampledSubscription.offerLatest(
      offer  = () => offers.next(),
      remove = () =>
        removes += 1; None
      ,
      commit = () => fail("a queued retry must not commit a second copy"),
    )
    assertEquals(lost, 0L)
    assertEquals(removes, 1)

  test("a replacement that never queues counts that window and does not commit it"):
    val offers  = Iterator(false, false)
    var commits = 0
    val lost    = SampledSubscription.offerLatest(
      offer  = () => offers.next(),
      remove = () => None,
      commit = () => commits += 1,
    )
    assertEquals(lost, 1L)
    assertEquals(commits, 0)
    assert(!offers.hasNext)

  test("removing a queued window commits its replacement and counts only that removal"):
    var offers  = 0
    var commits = 0
    val lost    = SampledSubscription.offerLatest(
      offer = () =>
        offers += 1
        false
      ,
      remove = () => Some(()),
      commit = () => commits += 1,
    )
    assertEquals(lost, 1L)
    assertEquals(offers, 1)
    assertEquals(commits, 1)

  test("a missed receive still replaces the queued window on the next removal"):
    val removed = Iterator[Option[Any]](None, Some(()))
    var commits = 0
    val lost    = SampledSubscription.offerLatest(
      offer  = () => false,
      remove = () => removed.next(),
      commit = () => commits += 1,
    )
    assertEquals(lost, 1L)
    assertEquals(commits, 1)
    assert(!removed.hasNext)

  test("an empty sampling window is not queued"):
    val source             = Channel.buffered[Event](1)
    val (clock, published) = scriptedClock(
      times = Vector(
        0L,    // window deadline: 1 s
        second, // deadline reached with no events: nothing to publish
      ),
      afterwards = 0L,
    )
    val subscription = new ObsSubscription(channel = source, losses = () => 0L, nanoTime = clock)
    val result       = subscription.withLatestBy(interval = 1.second, maxKeys = 1)(key = _.eventType): sampled =>
      published.receive()
      assertEquals(sampled.droppedWindows, 0L)
      source.done()
      assertEquals(sampled.next(), Next.Ended)
    assertEquals(result, Right(()))

  test("sampling replaces an unread window and counts that loss deterministically"):
    val source = Channel.buffered[Event](2)
    source.send(event(index = 1))
    source.send(event(index = 2))
    val (clock, published) = scriptedClock(
      times = Vector(
        0L,        // first window deadline: 1 s
        0L,        // before taking event 1
        second,    // first deadline reached: queue the window holding event 1
        second,    // second window deadline: 2 s
        second,    // before taking event 2
        2 * second, // second deadline reached: replace the unread first window
      ),
      afterwards = 2 * second,
    )
    val subscription = new ObsSubscription(channel = source, losses = () => 0L, nanoTime = clock)
    val result       = subscription.withLatestBy(interval = 1.second, maxKeys = 1)(key = _.eventType): sampled =>
      published.receive()
      assertEquals(sampled.droppedWindows, 1L)
      sampled.next() match
        case Next.Item(window) => assertEquals(window.values, Vector("Telemetry" -> event(index = 2)))
        case other             => fail(s"Expected a window, got $other")
    assertEquals(result, Right(()))

  test("raw subscription flow emits queued events and completes cleanly"):
    val channel = Channel.buffered[Event](1)
    channel.send(event(index = 1))
    channel.done()
    assertEquals(
      new ObsSubscription(channel = channel, losses = () => 0L).flow.runToList(),
      List(Right(event(index = 1))),
    )

  test("raw subscription flow emits the concrete terminal failure once"):
    val channel = Channel.buffered[Event](1)
    channel.error(new SessionTerminated(error = ObsError.Overflow(resource = "event subscription")))
    assertEquals(
      new ObsSubscription(channel = channel, losses = () => 0L).flow.runToList(),
      List(Left(ObsError.Overflow(resource = "event subscription"))),
    )

  test("typed subscription flow emits concrete failure once"):
    val channel = Channel.buffered[Event](1)
    channel.error(new SessionTerminated(error = ObsError.Overflow(resource = "typed")))
    val selector     = EventSelector[Event]("Telemetry")(Some(_))
    val subscription =
      new TypedObsSubscription(source = new ObsSubscription(channel = channel, losses = () => 0L), selector = selector)
    assertEquals(subscription.flow.runToList(), List(Left(ObsError.Overflow(resource = "typed"))))

  test("sampled subscription flow emits concrete failure once"):
    val source = new ObsSubscription(channel = Channel.buffered[Event](1), losses = () => 0L)
    val output = Channel.buffered[EventWindow[String]](1)
    output.error(new SessionTerminated(error = ObsError.Overflow(resource = "sampled")))
    val subscription = new SampledSubscription(channel = output, drops = new AtomicLong(0L), source = source)
    assertEquals(subscription.flow.runToList(), List(Left(ObsError.Overflow(resource = "sampled"))))

  test("diagnostic subscription flow emits concrete failure once"):
    val channel = Channel.buffered[SessionDiagnostic](1)
    channel.error(new SessionTerminated(error = ObsError.Overflow(resource = "diagnostics")))
    assertEquals(
      new ObsDiagnosticsSubscription(channel = channel, losses = () => 0L).flow.runToList(),
      List(Left(ObsError.Overflow(resource = "diagnostics"))),
    )
