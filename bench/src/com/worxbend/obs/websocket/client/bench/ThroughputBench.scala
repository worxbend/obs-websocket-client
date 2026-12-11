package com.worxbend.obs.websocket.client.bench

import java.util.concurrent.TimeUnit
import org.openjdk.jmh.annotations.*

/** Shared JMH configuration: benchmark-scoped state, throughput in ops/s, 3 forks, 3x1 s warmup, 5x1 s measurement.
  * JMH inherits these annotations, so subclasses declare only parameters, setup and benchmark methods.
  */
@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.Throughput))
@OutputTimeUnit(TimeUnit.SECONDS)
@Fork(3)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
abstract class ThroughputBench
