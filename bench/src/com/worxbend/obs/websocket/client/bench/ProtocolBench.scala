package com.worxbend.obs.websocket.client.bench

import com.worxbend.obs.websocket.client.protocol.*
import java.util.concurrent.TimeUnit
import org.openjdk.jmh.annotations.*
import org.openjdk.jmh.infra.Blackhole

/** Inbound envelope path: `Protocol.decode` (parse, `op` int, `d` object) per frame shape. */
@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.Throughput))
@OutputTimeUnit(TimeUnit.SECONDS)
@Fork(3)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
class ProtocolBench:
  @Param(Array("event", "response", "meters"))
  var frame: String = scala.compiletime.uninitialized

  private var text: String = scala.compiletime.uninitialized

  @Setup(Level.Trial)
  def setup(): Unit =
    text = frame match
      case "event"    => Frames.event
      case "response" => Frames.response
      case "meters"   => Frames.meters
      case other      => throw IllegalArgumentException(s"unknown frame: $other")
    val _ = required(result = Protocol.decode(text = text), what = s"$frame frame must decode")

  @Benchmark
  def protocolDecode(bh: Blackhole): Unit = bh.consume(Protocol.decode(text = text))

/** Typed event decode of the 64-input `InputVolumeMeters` payload, envelope already parsed. */
@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.Throughput))
@OutputTimeUnit(TimeUnit.SECONDS)
@Fork(3)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
class EventDecodeBench:
  private var eventData: JsonObject = scala.compiletime.uninitialized

  @Setup(Level.Trial)
  def setup(): Unit =
    val envelope = decoded(text = Frames.meters).data
    eventData = required(result = envelope.obj(name = "eventData"), what = "meters fixture must carry eventData")
    val _ = required(
      result = Event.decode(eventType = "InputVolumeMeters", data = eventData),
      what   = "meters event must decode",
    )

  @Benchmark
  def metersEventDecode(bh: Blackhole): Unit =
    bh.consume(Event.decode(eventType = "InputVolumeMeters", data = eventData))
