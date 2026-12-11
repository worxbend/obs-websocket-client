package com.worxbend.obs.websocket.client.examples

import com.worxbend.obs.websocket.client.ObsConfig
import com.worxbend.obs.websocket.client.protocol.Protocol
import com.worxbend.obs.websocket.client.transport.sttp.LocalWebSocketPeer
import java.io.ByteArrayOutputStream
import java.net.Socket
import munit.FunSuite
import TestResults.orFail

class QuickstartSuite extends FunSuite:
  private def serve(socket: Socket): Unit =
    LocalWebSocketPeer.upgrade(socket = socket)
    LocalWebSocketPeer.send(socket = socket, text = """{"op":0,"d":{"obsWebSocketVersion":"5.7.0","rpcVersion":1}}""")
    val _ = LocalWebSocketPeer.receive(socket = socket)
    LocalWebSocketPeer.send(socket = socket, text = """{"op":2,"d":{"negotiatedRpcVersion":1}}""")
    // Three requests arrive in order: the internal GetVersion capability probe that ObsClient.run sends before
    // invoking user code, then Quickstart's own GetVersion and GetSceneList. The probe has no shared named
    // constant; removing it or the discovery requests requires adjusting this count.
    for _ <- 1 to 3 do
      val request = orFail(
        result = Protocol.decode(text = LocalWebSocketPeer.receive(socket = socket)._2),
        what   = "decode client frame",
      ).data
      val kind = orFail(result = request.string(name = "requestType"), what = "requestType")
      val id   = orFail(result = request.string(name = "requestId"), what = "requestId")
      val data = if kind == "GetVersion" then
        """{"obsVersion":"32.0","obsWebSocketVersion":"5.7.0","rpcVersion":1,"availableRequests":["GetVersion","GetSceneList"],"supportedImageFormats":["png"],"platform":"linux","platformDescription":"test peer"}"""
      else
        """{"currentProgramSceneName":null,"currentProgramSceneUuid":null,"currentPreviewSceneName":null,"currentPreviewSceneUuid":null,"scenes":[]}"""
      LocalWebSocketPeer.send(
        socket = socket,
        text   =
          s"""{"op":7,"d":{"requestType":"$kind","requestId":"$id","requestStatus":{"result":true,"code":100},"responseData":$data}}""",
      )
    assertEquals(LocalWebSocketPeer.receive(socket = socket)._1, 8)

  test("read-only discovery returns version and scene catalog"):
    val result = LocalWebSocketPeer.run(server = serve): uri =>
      Quickstart.run(config = ObsConfig(uri = uri))
    assertEquals(result.map((version, scenes) => (version.obsVersion, scenes.scenes.size)), Right(("32.0", 0)))

  test("CLI reports discovery without mutating OBS"):
    val out    = new ByteArrayOutputStream
    val err    = new ByteArrayOutputStream
    val status = LocalWebSocketPeer.run(server = serve): uri =>
      Console.withOut(out):
        Console.withErr(err):
          Quickstart.execute(args = Array(uri), environment = Map.empty)
    assertEquals(status, 0)
    assertEquals(err.toString("UTF-8"), "")
    assertEquals(out.toString("UTF-8"), s"OBS 32.0: 0 scenes${System.lineSeparator}")

  test("CLI reports invalid input without attempting a socket"):
    val out = new ByteArrayOutputStream
    val err = new ByteArrayOutputStream
    Console.withOut(out):
      Console.withErr(err):
        assertEquals(Quickstart.execute(args = Array("invalid"), environment = Map.empty), 1)
    assertEquals(out.toString("UTF-8"), "")
    val failure = err.toString("UTF-8")
    assert(failure.startsWith("OBS connection failed: "), failure)
    assert(failure.contains("InvalidConfiguration"), failure)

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
