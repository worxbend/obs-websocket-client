package com.worxbend.obs.websocket.client.examples

import com.worxbend.obs.websocket.client.ObsConfig
import com.worxbend.obs.websocket.client.transport.sttp.{rightValue, LocalWebSocketPeer}
import java.net.Socket
import munit.FunSuite

class QuickstartSuite extends FunSuite:
  /** The internal GetVersion capability probe that ObsClient.run sends before invoking user code, then Quickstart's
    * own GetVersion and GetSceneList, in that order.
    */
  private val ExpectedRequests = Vector("GetVersion", "GetVersion", "GetSceneList")

  private def serve(socket: Socket): Unit =
    LocalWebSocketPeer.identify(socket = socket)
    val kinds = Vector.newBuilder[String]
    for _ <- ExpectedRequests do
      val request = LocalWebSocketPeer.receiveMessage(socket = socket)
      val kind    = request.data.string(name = "requestType").rightValue
      kinds += kind
      val data = if kind == "GetVersion" then
        """{"obsVersion":"32.0","obsWebSocketVersion":"5.7.0","rpcVersion":1,"availableRequests":["GetVersion","GetSceneList"],"supportedImageFormats":["png"],"platform":"linux","platformDescription":"test peer"}"""
      else
        """{"currentProgramSceneName":null,"currentProgramSceneUuid":null,"currentPreviewSceneName":null,"currentPreviewSceneUuid":null,"scenes":[]}"""
      LocalWebSocketPeer.respond(socket = socket, request = request, responseData = data)
    assertEquals(kinds.result(), ExpectedRequests)
    LocalWebSocketPeer.expectClose(socket = socket)

  test("read-only discovery returns version and scene catalog"):
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      Quickstart.run(config = ObsConfig(uri = uri))
    assertEquals(result.map((version, scenes) => (version.obsVersion, scenes.scenes.size)), Right(("32.0", 0)))

  test("CLI reports discovery without mutating OBS"):
    val (status, stdout, stderr) = LocalWebSocketPeer.run(server = serve): uri =>
      CliProcess.captureConsole:
        Quickstart.execute(args = Array(uri), environment = Map.empty)
    assertEquals(status, 0)
    assertEquals(stderr, "")
    assertEquals(stdout, s"OBS 32.0: 0 scenes${System.lineSeparator}")

  test("CLI reports invalid input without attempting a socket"):
    val (status, stdout, stderr) = CliProcess.captureConsole:
      Quickstart.execute(args = Array("invalid"), environment = Map.empty)
    assertEquals(status, 1)
    assertEquals(stdout, "")
    assert(stderr.startsWith("OBS connection failed: "), stderr)
    assert(stderr.contains("InvalidConfiguration"), stderr)

  test("configuration delegates to the shared CLI resolution"):
    val args        = Array("ws://example.test:4455")
    val environment = Map("OBS_WS_PASSWORD" -> "secret")
    val config      = Quickstart.configuration(args = args, environment = environment)
    val expected    = CliConfiguration.fromCli(args = args, environment = environment)
    assertEquals(config.uri, expected.uri)
    assertEquals(config.passwordProvider.password(), expected.passwordProvider.password())

  test("CLI process exits unsuccessfully when configuration is invalid"):
    val (status, diagnostic) = CliProcess.runMain("com.worxbend.obs.websocket.client.examples.Quickstart", "invalid")
    assertEquals(status, 1)
    assert(diagnostic.contains("OBS connection failed: InvalidConfiguration"), diagnostic)
