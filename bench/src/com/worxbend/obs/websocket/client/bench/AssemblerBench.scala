package com.worxbend.obs.websocket.client.bench

import com.worxbend.obs.websocket.client.ObsError
import com.worxbend.obs.websocket.client.protocol.Protocol
import com.worxbend.obs.websocket.client.transport.MessageAssembler
import java.util.concurrent.TimeUnit
import org.openjdk.jmh.annotations.*
import org.openjdk.jmh.infra.Blackhole

/** One text message split into N fragments through a fresh `MessageAssembler`, as each transport read does; N = 1 hits
  * the lone-fragment shortcut.
  */
@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.Throughput))
@OutputTimeUnit(TimeUnit.SECONDS)
@Fork(3)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
class AssemblerBench:
  @Param(Array("1024", "4194304"))
  var size: Int = 0

  @Param(Array("1", "16"))
  var fragments: Int = 1

  private val maxMessageBytes = Protocol.defaultMaxBytes

  private var parts: Array[String] = scala.compiletime.uninitialized

  @Setup(Level.Trial)
  def setup(): Unit =
    val payload   = "x" * size
    val sliceSize = math.ceil(size.toDouble / fragments).toInt
    parts = payload.grouped(sliceSize).toArray
    require(parts.length == fragments, s"payload must split into $fragments fragments")
    require(assemble() == Right(Some(payload)), "fragments must assemble to the original payload")

  @Benchmark
  def fragmented(bh: Blackhole): Unit = bh.consume(assemble())

  private def assemble(): Either[ObsError, Option[String]] =
    val assembler                                = new MessageAssembler(maxMessageBytes = maxMessageBytes)
    var result: Either[ObsError, Option[String]] = Right(None)
    var index                                    = 0
    while index < parts.length do
      result = assembler.appendFragment(payload = parts(index), finalFragment = index == parts.length - 1)
      index += 1
    result
