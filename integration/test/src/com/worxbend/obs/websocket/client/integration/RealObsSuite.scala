package com.worxbend.obs.websocket.client.integration

import com.worxbend.obs.websocket.client.{EventSubscriptions, Next, ObsConfig, ObsError, PasswordProvider}
import com.worxbend.obs.websocket.client.protocol.enums.WebSocketCloseCode
import com.worxbend.obs.websocket.client.protocol.events.CurrentProgramSceneChanged
import com.worxbend.obs.websocket.client.protocol.requests.{
  CreateScene,
  GetInputList,
  GetSceneList,
  GetVersion,
  RemoveScene,
  SetCurrentProgramScene,
}
import com.worxbend.obs.websocket.client.protocol.Field
import com.worxbend.obs.websocket.client.transport.sttp.SttpObsClient
import java.util.UUID
import munit.FunSuite
import ox.timeoutOption
import scala.util.Using

/** Opt-in discovery plus separately enabled disposable scene mutations; absence is an explicit skip. */
class RealObsSuite extends FunSuite:
  private val disposableObsRequired: String = "Disposable OBS is required"
  private val authenticationFailedCode: Int = WebSocketCloseCode.AuthenticationFailed.value.toInt

  private def requireDisposable(): Unit =
    assume(sys.env.get("OBS_INTEGRATION_DISPOSABLE").contains("true"), disposableObsRequired)

  extension [A](result: Either[ObsError, A])
    private def orFail(step: String): A = result.fold(error => fail(s"$step failed: $error"), identity)

  private def disposableConfig(): ObsConfig =
    val url      = sys.env.get("OBS_WS_URL").filter(_.nonEmpty).getOrElse(fail("Explicit OBS_WS_URL is required"))
    val password =
      sys.env.get("OBS_WS_PASSWORD").filter(_.nonEmpty).getOrElse(fail("Nonempty OBS_WS_PASSWORD is required"))
    ObsConfig(uri = url, passwordProvider = PasswordProvider.fixed(value = Some(password)))

  test("disposable real OBS rejects an incorrect password"):
    requireDisposable()
    val configured = disposableConfig()
    val config     = configured.copy(passwordProvider =
      PasswordProvider.fixed(value = Some(s"deliberately-wrong-${UUID.randomUUID()}"))
    )
    SttpObsClient.connect(config = config)(_ => ()) match
      case Left(ObsError.Authentication(_, Some(code))) if code == authenticationFailedCode => ()
      case other => fail(s"Expected OBS authentication rejection with code $authenticationFailedCode, received $other")
    println(s"Verified incorrect-password authentication rejection with close code $authenticationFailedCode")

  test("disposable real OBS authenticates and returns version and scenes"):
    requireDisposable()
    val config = disposableConfig()
    val result = SttpObsClient.connect(config = config): session =>
      for
        version <- session.request(request = GetVersion())
        scenes  <- session.request(request = GetSceneList())
      yield (version, scenes)
    val (version, scenes) = result.flatten.orFail(step = "OBS verification")
    assertEquals(version.rpcVersion, BigDecimal(1))
    assert(
      version.obsWebSocketVersion.startsWith("5."),
      s"Expected obs-websocket 5.x, received ${version.obsWebSocketVersion}",
    )
    assert(scenes.scenes.nonEmpty, "Expected at least one scene")
    println(
      s"Verified read-only OBS ${version.obsVersion}, WebSocket ${version.obsWebSocketVersion}, ${scenes.scenes.size} scenes"
    )

  test("disposable real OBS acknowledges subscription updates without disconnecting"):
    requireDisposable()
    val result = SttpObsClient.connect(config = disposableConfig()): session =>
      // Each request after a reidentify forces its uncorrelated Identified ack to arrive first (the server
      // processes frames in order), so a zero observed backlog proves the ack was actually received.
      for
        _             <- session.reidentify(subscriptions = EventSubscriptions.none)
        _             <- session.request(request = GetVersion())
        firstBacklog  <- session.pendingReidentifyAcks
        _             <- session.reidentify(subscriptions = EventSubscriptions.normal)
        _             <- session.request(request = GetVersion())
        secondBacklog <- session.pendingReidentifyAcks
      yield (firstBacklog, secondBacklog)
    val (firstBacklog, secondBacklog) =
      result.flatten.orFail(step = "Reidentify verification")
    assertEquals(firstBacklog, 0, "Server never acknowledged the first Reidentify")
    assertEquals(secondBacklog, 0, "Server never acknowledged the second Reidentify")
    println("Verified Reidentify acknowledgements preserve the live OBS session")

  test("empty disposable OBS scene switching broadcasts a typed event and cleans up"):
    requireDisposable()
    assume(
      sys.env.get("OBS_INTEGRATION_SCENE_MUTATIONS").contains("true"),
      "Only the isolated Docker smoke launcher enables temporary scene mutations",
    )
    val config = disposableConfig()
    val result = SttpObsClient.connect(config = config): session =>
      val before =
        session.request(request = GetSceneList()).orFail(step = "Scene discovery")
      val inputs =
        session.request(request = GetInputList()).orFail(step = "Input discovery")
      assertEquals(before.scenes.size, 1, "Mutating test requires exactly one disposable default scene")
      assert(inputs.inputs.isEmpty, "Mutating test requires a source-free disposable collection")
      val original  = before.currentProgramSceneName.getOrElse(fail("Expected a current program scene"))
      val temporary = "obs-websocket-client-disposable-test"
      assertNotEquals(original, temporary)
      val _ = session
        .request(request = CreateScene(sceneName = temporary))
        .orFail(step = "Scene creation")
      // Using.resource always runs this cleanup; when the scene checks already failed, a cleanup failure is attached
      // as suppressed instead of masking the primary failure.
      final case class TemporaryScene(name: String)
      given Using.Releasable[TemporaryScene] = scene =>
        val restored = session.request(request = SetCurrentProgramScene(sceneName = Field.Value(value = original)))
        val removed  = session.request(request = RemoveScene(sceneName = Field.Value(value = scene.name)))
        assert(
          restored.isRight && removed.isRight,
          s"Disposable scene cleanup failed: restore=$restored, remove=$removed",
        )
      Using.resource(TemporaryScene(name = temporary)): _ =>
        val observed = session.withEvents(selector = CurrentProgramSceneChanged.selector): events =>
          val _ = session
            .request(request = SetCurrentProgramScene(sceneName = Field.Value(value = temporary)))
            .orFail(step = "Scene switch")
          val changed = timeoutOption(config.requestTimeout)(events.next())
            .getOrElse(fail("Scene event deadline exceeded")) match
            case Next.Item(event)   => event
            case Next.Failed(error) => fail(s"Scene subscription failed: $error")
            case Next.Ended         => fail("Scene subscription ended")
          assertEquals(changed.sceneName, temporary)
          val switched =
            session
              .request(request = GetSceneList())
              .orFail(step = "Scene verification")
          assertEquals(switched.currentProgramSceneName, Some(temporary))
        assertEquals(observed, Right(()))
      val remaining =
        session
          .request(request = GetSceneList())
          .orFail(step = "Scene cleanup verification")
      assertEquals(remaining.scenes.size, 1)
      println("Verified disposable scene creation, switching, event delivery, restoration and removal")
    assertEquals(result, Right(()))
