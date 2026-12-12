package com.worxbend.obs.websocket.client.bench

import com.worxbend.obs.websocket.client.{
  ConnectionMetadata,
  ConnectionState,
  EventRepresentation,
  ObsConfig,
  ObsError,
  OverflowPolicy,
  SessionDiagnostic,
  SessionLogic,
}
import com.worxbend.obs.websocket.client.protocol.{Event, WireMessage}
import com.worxbend.obs.websocket.client.util.Utf8
import java.util.concurrent.atomic.AtomicLong
import org.openjdk.jmh.annotations.*
import org.openjdk.jmh.infra.Blackhole
import ox.channels.{Channel, ChannelClosed}

/** One decoded event frame through `SessionLogic.received`, no actor: stats, diagnostics, typed decode, fan-out.
  * Subscriber and diagnostic channels are drained every op, so no buffer ever fills.
  */
class DispatchBench extends ThroughputBench:
  @Param(Array("0", "1", "8"))
  var subscribers: Int = 0

  @Param(Array("0", "1"))
  var diagnostics: Int = 0

  private val channelCapacity: Int = 4

  private var logic: SessionLogic                         = scala.compiletime.uninitialized
  private var decodedEvent: Either[ObsError, WireMessage] = scala.compiletime.uninitialized
  private var bytes: Int                                  = 0
  private var events: Array[Channel[Event]]               = scala.compiletime.uninitialized
  private var records: Array[Channel[SessionDiagnostic]]  = scala.compiletime.uninitialized

  @Setup(Level.Trial)
  def setup(): Unit =
    val outgoing   = Channel.buffered[WireMessage](channelCapacity)
    val identified = Channel.buffered[Either[ObsError, ConnectionMetadata]](1)
    logic = new SessionLogic(
      config                 = ObsConfig(),
      authenticationPassword = None,
      outgoing               = outgoing,
      identified             = identified,
    )
    val hello = """{"op":0,"d":{"obsWebSocketVersion":"5.6.3","rpcVersion":1}}"""
    require(logic.incoming(message = decoded(text = hello)), "hello must be accepted")
    val identifiedFrame = """{"op":2,"d":{"negotiatedRpcVersion":1}}"""
    require(logic.incoming(message = decoded(text = identifiedFrame)), "identify must complete")
    require(logic.phase == ConnectionState.Ready, "session must be ready")
    events = Array.tabulate(subscribers): index =>
      val channel = Channel.buffered[Event](channelCapacity)
      required(
        result = logic.subscribe(
          id             = s"e$index",
          channel        = channel,
          types          = Set.empty,
          policy         = OverflowPolicy.Fail,
          representation = EventRepresentation.Typed,
          dropped        = new AtomicLong(0L),
        ),
        what = "event subscription must register",
      )
      channel
    records = Array.tabulate(diagnostics): index =>
      val channel = Channel.buffered[SessionDiagnostic](channelCapacity)
      required(
        result = logic.subscribeDiagnostics(id = s"d$index", channel = channel, dropped = new AtomicLong(0L)),
        what   = "diagnostic subscription must register",
      )
      channel
    decodedEvent = Right(decoded(text = Frames.event))
    bytes        = Utf8.recordedLength(encodedBytes = Utf8.encodedLength(text = Frames.event))
    require(logic.received(bytes = bytes, decoded = decodedEvent), "event frame must be accepted")
    (events.iterator ++ records.iterator).foreach: channel =>
      channel.tryReceiveOrClosed() match
        case null | _: ChannelClosed => throw new IllegalStateException("every subscriber must receive the event frame")
        case _                       => ()
    require(logic.phase == ConnectionState.Ready, "session must stay ready after dispatch")

  @Benchmark
  def received(bh: Blackhole): Unit =
    bh.consume(logic.received(bytes = bytes, decoded = decodedEvent))
    var index = 0
    while index < events.length do
      bh.consume(events(index).tryReceiveOrClosed())
      index += 1
    index = 0
    while index < records.length do
      bh.consume(records(index).tryReceiveOrClosed())
      index += 1
