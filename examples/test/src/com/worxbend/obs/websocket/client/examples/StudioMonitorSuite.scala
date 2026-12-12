package com.worxbend.obs.websocket.client.examples

import com.worxbend.obs.websocket.client.protocol.enums.ObsOutputState
import com.worxbend.obs.websocket.client.protocol.events.InputVolumeMeters
import com.worxbend.obs.websocket.client.protocol.requests.GetStreamStatusResponse
import com.worxbend.obs.websocket.client.transport.sttp.{rightValue, LocalWebSocketPeer, SttpObsClient, SttpOptions}
import com.worxbend.obs.websocket.client.{ObsConfig, ObsError}
import java.io.IOException
import java.net.{Socket, SocketTimeoutException}
import munit.FunSuite
import scala.collection.mutable
import scala.concurrent.duration.*

class StudioMonitorSuite extends FunSuite:
  private def greet(socket: Socket, availableRequests: String = "\"GetVersion\",\"GetStreamStatus\""): Unit =
    LocalWebSocketPeer.identify(socket = socket)
    // The internal capability probe ObsClient.run sends before invoking user code.
    val request = LocalWebSocketPeer.receiveMessage(socket = socket)
    assertEquals(request.data.string(name = "requestType"), Right("GetVersion"))
    LocalWebSocketPeer.respond(
      socket       = socket,
      request      = request,
      responseData =
        s"""{"obsVersion":"32.0","obsWebSocketVersion":"5.7.0","rpcVersion":1,"availableRequests":[$availableRequests],"supportedImageFormats":["png"],"platform":"linux","platformDescription":"test peer"}""",
    )

  private def sendEvent(socket: Socket, eventType: String, intent: Int, data: String): Unit =
    LocalWebSocketPeer.send(
      socket = socket,
      text   = s"""{"op":5,"d":{"eventType":"$eventType","eventIntent":$intent,"eventData":$data}}""",
    )

  private val OutputsIntent = 64 // EventSubscription.Outputs

  /** What the capability gate reports when the server does not advertise GetStreamStatus. */
  private val UnsupportedStatusLine = "stream status unavailable: UnsupportedRequest(GetStreamStatus)"

  private def streamState(socket: Socket, active: Boolean, state: String): Unit =
    sendEvent(
      socket    = socket,
      eventType = "StreamStateChanged",
      intent    = OutputsIntent,
      data      = s"""{"outputActive":$active,"outputState":"$state"}""",
    )

  /** Answer one GetStreamStatus. The client's baseline snapshot arrives right after the subscription goes live, so
    * answering it first also proves to this peer that subsequent events will be delivered, not dropped.
    */
  private def streamStatus(socket: Socket, result: Boolean, skipped: Int, total: Int): Unit =
    val request = LocalWebSocketPeer.receiveMessage(socket = socket)
    val kind    = request.data.string(name = "requestType").rightValue
    assertEquals(kind, "GetStreamStatus")
    if result then
      LocalWebSocketPeer.respond(
        socket       = socket,
        request      = request,
        responseData =
          s"""{"outputActive":true,"outputReconnecting":true,"outputTimecode":"00:00:10.000","outputDuration":10000,"outputCongestion":0.25,"outputBytes":123456,"outputSkippedFrames":$skipped,"outputTotalFrames":$total}""",
      )
    else
      val id = request.data.string(name = "requestId").rightValue
      LocalWebSocketPeer.send(
        socket = socket,
        text   =
          s"""{"op":7,"d":{"requestType":"$kind","requestId":"$id","requestStatus":{"result":false,"code":702,"comment":"encoder overloaded"}}}""", // RequestProcessingFailed (comment required)
      )

  test("reacts to stream and record events and snapshots health only on transitions"):
    val lines                       = mutable.Buffer.empty[String]
    def serve(socket: Socket): Unit =
      greet(socket                = socket)
      streamStatus(socket, result = true, skipped  = 0, total    = 0) // baseline
      streamState(socket          = socket, active = true, state = ObsOutputState.OBS_WEBSOCKET_OUTPUT_STARTED.value)
      streamState(socket = socket, active = true, state = ObsOutputState.OBS_WEBSOCKET_OUTPUT_RECONNECTING.value)
      streamStatus(socket, result = true, skipped = 30, total = 6000)
      sendEvent(
        socket,
        "RecordStateChanged",
        OutputsIntent,
        """{"outputActive":false,"outputState":"OBS_WEBSOCKET_OUTPUT_STOPPED","outputPath":"/videos/show.mkv"}""",
      )
      streamState(socket          = socket, active = false, state = ObsOutputState.OBS_WEBSOCKET_OUTPUT_STOPPED.value)
      streamStatus(socket, result = true, skipped  = 40, total    = 1000)
      sendEvent(socket, "ExitStarted", 1, """{}""")
      LocalWebSocketPeer.expectClose(socket = socket)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      StudioMonitor.run(config = ObsConfig(uri = uri), report = lines += _)
    assertEquals(result, Right(()))
    assertEquals(
      lines.toVector,
      Vector(
        "stream health: skipped 0 of 0 frames (0%), congestion 0.25, 123456 bytes sent",
        "stream: OBS_WEBSOCKET_OUTPUT_STARTED (active=true)",
        "stream: OBS_WEBSOCKET_OUTPUT_RECONNECTING (active=true)",
        "stream health: skipped 30 of 6000 frames (0.50%), congestion 0.25, 123456 bytes sent",
        "record: OBS_WEBSOCKET_OUTPUT_STOPPED (active=false) -> /videos/show.mkv",
        "stream: OBS_WEBSOCKET_OUTPUT_STOPPED (active=false)",
        "stream health: skipped 40 of 1000 frames (4.00%), congestion 0.25, 123456 bytes sent",
        "obs is shutting down",
      ),
    )

  test("reports a failed status snapshot without ending the monitor"):
    val lines                       = mutable.Buffer.empty[String]
    def serve(socket: Socket): Unit =
      greet(socket                = socket)
      streamStatus(socket, result = true, skipped = 0, total = 0) // baseline
      streamState(socket = socket, active = true, state = ObsOutputState.OBS_WEBSOCKET_OUTPUT_RECONNECTING.value)
      streamStatus(socket, result = false, skipped = 0, total = 0)
      sendEvent(socket, "ExitStarted", 1, """{}""")
      LocalWebSocketPeer.expectClose(socket = socket)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      StudioMonitor.run(config = ObsConfig(uri = uri), report = lines += _)
    assertEquals(result, Right(()))
    assertEquals(lines(0), "stream health: skipped 0 of 0 frames (0%), congestion 0.25, 123456 bytes sent")
    assertEquals(lines(1), "stream: OBS_WEBSOCKET_OUTPUT_RECONNECTING (active=true)")
    assert(lines(2).startsWith("stream status unavailable: RequestRejected(GetStreamStatus,"), lines)
    assert(lines(2).endsWith(",702,Some(encoder overloaded))"), lines)
    assertEquals(lines.last, "obs is shutting down")
    assertEquals(lines.size, 4)

  test("snapshots degrade to log lines when the server does not advertise GetStreamStatus"):
    val lines                       = mutable.Buffer.empty[String]
    val subscribed                  = new java.util.concurrent.CountDownLatch(1)
    def serve(socket: Socket): Unit =
      greet(socket = socket, availableRequests = "\"GetVersion\"")
      // Snapshots are rejected locally by the capability gate before any request reaches the wire, so wait
      // until the baseline report proves session.withEvents has registered the subscription.
      if !subscribed.await(5, java.util.concurrent.TimeUnit.SECONDS) then
        fail(message = "timed out waiting for baseline snapshot report")
      streamState(socket = socket, active = true, state = StudioMonitor.StreamReconnectingState)
      sendEvent(socket, "ExitStarted", 1, """{}""")
      LocalWebSocketPeer.expectClose(socket = socket)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      StudioMonitor.run(
        config = ObsConfig(uri = uri),
        report = line =>
          lines += line
          if line == UnsupportedStatusLine then subscribed.countDown(),
      )
    assertEquals(result, Right(()))
    assertEquals(
      lines.toVector,
      Vector(
        UnsupportedStatusLine,
        s"stream: ${StudioMonitor.StreamReconnectingState} (active=true)",
        UnsupportedStatusLine,
        "obs is shutting down",
      ),
    )

  test("default transport policy keeps quiet healthy sessions open without application polling"):
    assertEquals(StudioMonitor.DefaultTransportOptions.readIdleTimeout, None)
    val lines                       = mutable.Buffer.empty[String]
    def serve(socket: Socket): Unit =
      greet(socket                = socket)
      streamStatus(socket, result = true, skipped = 0, total = 0)
      Thread.sleep(300)
      sendEvent(socket, "ExitStarted", 1, """{}""")
      // Any timer-based application snapshot would arrive here instead of Close.
      LocalWebSocketPeer.expectClose(socket = socket)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      StudioMonitor.run(config = ObsConfig(uri = uri), report = lines += _)
    assertEquals(result, Right(()))
    assertEquals(lines.size, 2)
    assertEquals(lines.last, "obs is shutting down")

  test("an explicitly opted-in read-idle deadline also fails a silent healthy connection"):
    val lines                       = mutable.Buffer.empty[String]
    def serve(socket: Socket): Unit =
      greet(socket                = socket)
      streamStatus(socket, result = true, skipped  = 0, total    = 0) // baseline
      streamState(socket          = socket, active = true, state = ObsOutputState.OBS_WEBSOCKET_OUTPUT_STARTED.value)
      // Hold the socket open but silent past the read-idle deadline: only liveness detection can end the
      // monitor. Closing here would let TCP EOF (Transport 1006) win the race every time and mask a
      // readIdleTimeout regression behind an always-green either-error assertion. The drain ends when the
      // client gives up; a regression instead trips the peer's socket timeout and fails the test.
      try while socket.getInputStream.read() != -1 do ()
      catch
        case timedOut: SocketTimeoutException => throw timedOut
        case _: IOException                   => () // a reset from the closing client is EOF here
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      StudioMonitor.run(
        config  = ObsConfig(uri = uri),
        report  = lines += _,
        options = SttpOptions(readIdleTimeout = Some(2.seconds)),
      )
    assertEquals(
      lines.toVector,
      Vector(
        "stream health: skipped 0 of 0 frames (0%), congestion 0.25, 123456 bytes sent",
        "stream: OBS_WEBSOCKET_OUTPUT_STARTED (active=true)",
      ),
    )
    assert(
      result.left.toOption.exists {
        case _: ObsError.Timeout => true
        case _                   => false
      },
      result,
    )

  test("a server-initiated close surfaces the close code to the monitor"):
    val lines                       = mutable.Buffer.empty[String]
    val baselineSeen                = new java.util.concurrent.CountDownLatch(1)
    def serve(socket: Socket): Unit =
      greet(socket                = socket)
      streamStatus(socket, result = true, skipped = 0, total = 0) // baseline
      // Wait for the worker to report the baseline before closing; otherwise Close cancels the
      // worker before reportSnapshot runs. No event is sent here so close cannot race event delivery.
      if !baselineSeen.await(5, java.util.concurrent.TimeUnit.SECONDS) then
        fail(message = "timed out waiting for baseline snapshot report")
      LocalWebSocketPeer.sendClose(socket = socket, statusCode = 1000)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      StudioMonitor.run(
        config = ObsConfig(uri = uri),
        report = line =>
          lines += line
          baselineSeen.countDown(),
      )
    assertEquals(
      lines.toVector,
      Vector("stream health: skipped 0 of 0 frames (0%), congestion 0.25, 123456 bytes sent"),
    )
    assert(
      result.left.toOption.exists {
        case ObsError.Transport(_, Some(1000)) => true
        case _                                 => false
      },
      result,
    )

  test("a client-side close ends the monitor cleanly"):
    val lines                       = mutable.Buffer.empty[String]
    val baselineSeen                = new java.util.concurrent.CountDownLatch(1)
    def serve(socket: Socket): Unit =
      greet(socket                          = socket)
      streamStatus(socket, result           = true, skipped = 0, total = 0) // baseline
      LocalWebSocketPeer.expectClose(socket = socket)
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      SttpObsClient.connect(config = ObsConfig(uri = uri)): session =>
        ox.supervised:
          val _ = ox.fork:
            // Bounded wait: if the monitor fails before its baseline report, close anyway after 5s
            // instead of parking this fork until the harness timeout masks the real failure.
            val _ = baselineSeen.await(5, java.util.concurrent.TimeUnit.SECONDS)
            session.close()
          StudioMonitor.monitor(
            session = session,
            report  = line =>
              lines += line
              baselineSeen.countDown(),
          )
    assertEquals(result, Right(Right(())))
    assertEquals(
      lines.toVector,
      Vector("stream health: skipped 0 of 0 frames (0%), congestion 0.25, 123456 bytes sent"),
    )

  test("CLI runs the monitor to clean completion without exiting the process"):
    def serve(socket: Socket): Unit =
      greet(socket                = socket)
      streamStatus(socket, result = true, skipped = 0, total = 0) // baseline
      sendEvent(socket, "ExitStarted", 1, """{}""")
      LocalWebSocketPeer.expectClose(socket = socket)
    val (status, stdout, stderr) = LocalWebSocketPeer.run(server = serve): uri =>
      CliProcess.captureConsole:
        StudioMonitor.execute(args = Array(uri), environment = Map.empty)
    assertEquals(status, 0)
    assertEquals(stderr, "")
    assert(stdout.contains("stream health: skipped 0 of 0 frames (0%)"), stdout)
    assert(stdout.contains("obs is shutting down"), stdout)

  test("CLI process exits unsuccessfully when configuration is invalid"):
    val (status, diagnostic) =
      CliProcess.runMain("com.worxbend.obs.websocket.client.examples.StudioMonitor", "invalid")
    assertEquals(status, 1)
    assert(diagnostic.contains("OBS monitor failed: InvalidConfiguration"), diagnostic)

  test("status description guards an empty frame window"):
    val status = GetStreamStatusResponse(
      outputActive        = false,
      outputReconnecting  = false,
      outputTimecode      = "00:00:00.000",
      outputDuration      = BigDecimal(0),
      outputCongestion    = BigDecimal(0),
      outputBytes         = BigDecimal(0),
      outputSkippedFrames = BigDecimal(0),
      outputTotalFrames   = BigDecimal(0),
    )
    assertEquals(
      StudioMonitor.describeStatus(status = status),
      "stream health: skipped 0 of 0 frames (0%), congestion 0, 0 bytes sent",
    )

  test("recovery source reads stream and recording status in order from the real session"):
    val result = LocalWebSocketPeer.run(server = socket =>
      greet(socket, availableRequests = "\"GetVersion\",\"GetStreamStatus\",\"GetRecordStatus\"")
      streamStatus(socket, result     = true, skipped = 5, total = 100)
      val request = LocalWebSocketPeer.receiveMessage(socket = socket)
      assertEquals(request.data.string(name = "requestType"), Right("GetRecordStatus"))
      LocalWebSocketPeer.respond(
        socket       = socket,
        request      = request,
        responseData =
          """{"outputActive":false,"outputPaused":false,"outputTimecode":"00:00:00.000","outputDuration":0,"outputBytes":0}""",
      )
      LocalWebSocketPeer.expectClose(socket = socket)): uri =>
      SttpObsClient.connect(config = ObsConfig(uri = uri)): session =>
        StudioMonitor.observationSource(session).snapshot(StudioObservation.SnapshotKind.Recovery)
    assertEquals(
      result,
      Right(Right(Vector(
        "stream snapshot: active=true (reconnecting=true)",
        "stream health: skipped 5 of 100 frames (5.00%), congestion 0.25, 123456 bytes sent",
        "record snapshot: active=false (paused=false)",
      ))),
    )

  test("event description identifies OBS exit without an output state"):
    assertEquals(
      StudioMonitor.describe(event = com.worxbend.obs.websocket.client.protocol.events.ExitStarted()),
      Some("obs is shutting down"),
    )

  test("event description ignores events outside the watched set"):
    assertEquals(StudioMonitor.describe(event = InputVolumeMeters(inputs = Vector.empty)), None)

  test("snapshot worthiness follows the stream state"):
    assert(StudioMonitor.snapshotWorthy(state = StudioMonitor.StreamReconnectingState))
    assert(StudioMonitor.snapshotWorthy(state = StudioMonitor.StreamStoppedState))
    assert(!StudioMonitor.snapshotWorthy(state = "OBS_WEBSOCKET_OUTPUT_STARTED"))

  test("CLI reports invalid input without attempting a socket"):
    val (status, stdout, stderr) = CliProcess.captureConsole:
      StudioMonitor.execute(args = Array("invalid"), environment = Map.empty)
    assertEquals(status, 1)
    assertEquals(stdout, "")
    assert(stderr.startsWith("OBS monitor failed: "), stderr)
    assert(stderr.contains("InvalidConfiguration"), stderr)

  test("run validates monitor options before connecting"):
    assertEquals(
      StudioMonitor.run(
        config         = ObsConfig(),
        report         = _ => fail(message = "must not report"),
        monitorOptions = MonitorOptions(maxOverflowRecoveries = -1),
      ),
      Left(ObsError.InvalidConfiguration(message =
        "Monitor needs capacity >= 2, nonnegative recoveries, and positive shutdown deadline"
      )),
    )

  test("configuration delegates to the shared CLI resolution"):
    val args        = Array("ws://example.test:4455")
    val environment = Map("OBS_WS_PASSWORD" -> "secret")
    val config      = StudioMonitor.configuration(args = args, environment = environment)
    val expected    = CliConfiguration.fromCli(args = args, environment = environment)
    assertEquals(config.uri, expected.uri)
    assertEquals(config.passwordProvider.password(), expected.passwordProvider.password())
