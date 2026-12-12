package com.worxbend.obs.websocket.client.protocol

import com.worxbend.obs.websocket.client.protocol.models.*
import com.worxbend.obs.websocket.client.protocol.TestFixtures.{failure, orFail}
import munit.FunSuite

class ObjectModelSuite extends FunSuite:
  private val sceneId: String = "scene-id"

  private val fixtures                                               = TestFixtures.obj(name = "/model-fixtures.json")
  private val codecs: Vector[(String, ValueCodec[? <: ObjectModel])] = Vector(
    "Scene"              -> Scene.codec,
    "Input"              -> Input.codec,
    "SceneItem"          -> SceneItem.codec,
    "SceneItemTransform" -> SceneItemTransform.codec,
    "Monitor"            -> Monitor.codec,
    "Filter"             -> Filter.codec,
    "OutputFlags"        -> OutputFlags.codec,
    "Output"             -> Output.codec,
    "Transition"         -> Transition.codec,
    "PropertyItem"       -> PropertyItem.codec,
    "InputVolumeMeter"   -> InputVolumeMeter.codec,
    "Canvas"             -> Canvas.codec,
  )

  test("every model fixture has a codec under test"):
    assertEquals(codecs.map(_._1).toSet, fixtures.fields.keySet)

  codecs.foreach((name, codec) => modelTests(name = name, codec = codec))

  test("every view has value equality and hashing based on raw"):
    codecs.foreach: (name, codec) =>
      val valid  = fixtures.obj(name = name).orFail.obj(name = "valid").orFail
      val first  = codec.decode(value = valid, path = "payload").orFail
      val second = codec.decode(value = valid, path = "payload").orFail
      assertEquals(first, second, name)
      assertEquals(first.hashCode, second.hashCode, name)
      assertEquals(first.toString, s"$name($valid)", name)
      assertNotEquals[Any, Any](first, "not a model", name)
      val extended = valid.copy(fields = valid.fields.updated("futureSetting", JsonValue.Str(value = "changed")))
      assertNotEquals(first, codec.decode(value = extended, path = "payload").orFail, name)

  test("views of different model types never compare equal"):
    val scene    = fixtures.obj(name = "Scene").orFail.obj(name = "valid").orFail
    val input    = fixtures.obj(name = "Input").orFail.obj(name = "valid").orFail
    val combined = scene.copy(fields = scene.fields ++ input.fields)
    assertNotEquals[ObjectModel, ObjectModel](
      Scene.codec.decode(value = combined, path = "payload").orFail,
      Input.codec.decode(value = combined, path = "payload").orFail,
    )

  test("nested scene-item transform errors include the owning array index and field path"):
    val item      = fixtures.obj(name = "SceneItem").orFail.obj(name = "valid").orFail
    val malformed = item.copy(fields = item.fields.updated("sceneItemTransform", JsonObject.empty))
    val decoded   = ValueCodec
      .array(element = SceneItem.codec)
      .decode(value = JsonValue.Arr(value = Vector(item, malformed)), path = "sceneItems")
    assertEquals(decoded.failure.path, "sceneItems[1].sceneItemTransform.alignment")

  test("InputVolumeMeter reports nested channel-level element paths across repeated decodes"):
    val valid  = fixtures.obj(name = "InputVolumeMeter").orFail.obj(name = "valid").orFail
    val first  = InputVolumeMeter.codec.decode(value = valid, path = "payload").orFail
    val second = InputVolumeMeter.codec.decode(value = valid, path = "payload").orFail
    assertEquals(first, second)
    val badLevels = JsonValue.Arr(value =
      Vector(JsonValue.Arr(value = Vector(JsonValue.Num(value = BigDecimal(0.5)), JsonValue.Str(value = "bad"))))
    )
    val failed = InputVolumeMeter.codec.decode(
      value = valid.copy(fields = valid.fields.updated("inputLevelsMul", badLevels)),
      path  = "payload",
    )
    assertEquals(failed, Left(ProtocolError(path = "payload.inputLevelsMul[0][1]", message = "Expected number")))

  test("synthetic pre-UUID and current scene payloads decode without claiming live compatibility"):
    val old = JsonObject(fields =
      Map("sceneName" -> JsonValue.Str(value = "Main"), "sceneIndex" -> JsonValue.Num(value = BigDecimal(0)))
    )
    val modern = old.copy(fields = old.fields.updated("sceneUuid", JsonValue.Str(value = "server-assigned-identifier")))
    assertEquals(Scene.decode(data = old).orFail.sceneUuid, Field.Missing)
    assertEquals(Scene.decode(data = modern).orFail.sceneUuid, Field.Value(value = "server-assigned-identifier"))

  test("typed payload extensions cover every modeled response and event while retaining the raw API"):
    val views = Vector(
      ("GetCanvasListResponse", "canvases", "Canvas", true),
      ("GetSceneListResponse", "scenes", "Scene", true),
      ("GetInputListResponse", "inputs", "Input", true),
      ("GetSceneItemListResponse", "sceneItems", "SceneItem", true),
      ("GetGroupSceneItemListResponse", "sceneItems", "SceneItem", true),
      ("GetSceneItemTransformResponse", "sceneItemTransform", "SceneItemTransform", false),
      ("GetMonitorListResponse", "monitors", "Monitor", true),
      ("GetSourceFilterListResponse", "filters", "Filter", true),
      ("GetOutputListResponse", "outputs", "Output", true),
      ("GetSceneTransitionListResponse", "transitions", "Transition", true),
      ("GetInputPropertiesListPropertyItemsResponse", "propertyItems", "PropertyItem", true),
      ("InputVolumeMeters", "inputs", "InputVolumeMeter", true),
      ("SceneItemTransformChanged", "sceneItemTransform", "SceneItemTransform", false),
      ("SceneListChanged", "scenes", "Scene", true),
      ("SourceFilterListReindexed", "filters", "Filter", true),
    )
    // Only decoding views return Either; total views such as typedOutputState are covered separately.
    val extensions = TypedPayloads.getClass.getDeclaredMethods.toVector
      .filter(m =>
        java.lang.reflect.Modifier.isPublic(m.getModifiers) && m.getParameterCount == 1 &&
          m.getReturnType == classOf[Either[?, ?]]
      )
    assertEquals(extensions.map(_.getParameterTypes.head.getSimpleName).toSet, views.map(_._1).toSet)
    views.foreach: (owner, field, model, array) =>
      val response = owner.endsWith("Response")
      val name     = owner.stripSuffix("Response")
      val fixture  = TestFixtures.catalogFixture(kind = if response then "response" else "event", name = name)
      val raw      = fixtures.obj(name = model).orFail.obj(name = "valid").orFail
      val data     = fixture.obj(name = "valid").orFail
      def project(value: JsonValue): Either[ProtocolError, Any] =
        val payload = data.copy(fields = data.fields.updated(field, value))
        val decoded = if response then
          val requestFixture = TestFixtures.catalogFixture(kind = "request", name = name)
          Catalog
            .decodeRequest(name = name, data = requestFixture.obj(name = "valid").orFail)
            .orFail
            .decodeResponse(data = payload)
            .orFail
        else Event.decode(eventType = name, data = payload).orFail
        val method = extensions
          .find(_.getParameterTypes.head.getSimpleName == owner)
          .getOrElse(fail(message = s"No TypedPayloads extension for $owner"))
        method.invoke(TypedPayloads, decoded.asInstanceOf[Object]).asInstanceOf[Either[ProtocolError, Any]]
      val result    = project(value = if array then JsonValue.Arr(value = Vector(raw)) else raw)
      val projected = if array then result.orFail.asInstanceOf[Vector[ObjectModel]].head
      else result.orFail.asInstanceOf[ObjectModel]
      assertEquals(projected.raw, raw)
      val broken      = if array then JsonValue.Arr(value = Vector(raw, JsonObject.empty)) else JsonObject.empty
      val brokenPath  = if array then s"$field[1]." else s"$field."
      val brokenError = project(value = broken).swap.getOrElse(fail(message = s"Broken $owner.$field was accepted"))
      assert(brokenError.path.startsWith(brokenPath), brokenError)

  test("typedOutputState keeps known and unknown output states"):
    import com.worxbend.obs.websocket.client.protocol.enums.ObsOutputState
    import com.worxbend.obs.websocket.client.protocol.events.*
    import TypedPayloads.*
    val known = StreamStateChanged(outputActive = true, outputState = "OBS_WEBSOCKET_OUTPUT_STARTED")
    assertEquals(known.typedOutputState, ObsOutputState.OBS_WEBSOCKET_OUTPUT_STARTED)
    val unknown = VirtualcamStateChanged(outputActive = false, outputState = "FUTURE_STATE")
    assertEquals(unknown.typedOutputState, ObsOutputState(value = "FUTURE_STATE"))
    val record =
      RecordStateChanged(outputActive = false, outputState = "OBS_WEBSOCKET_OUTPUT_STOPPED", outputPath = None)
    assertEquals(record.typedOutputState, ObsOutputState.OBS_WEBSOCKET_OUTPUT_STOPPED)
    val replay = ReplayBufferStateChanged(outputActive = false, outputState = "OBS_WEBSOCKET_OUTPUT_PAUSED")
    assertEquals(replay.typedOutputState, ObsOutputState.OBS_WEBSOCKET_OUTPUT_PAUSED)

  test("name and UUID references select exactly one field and retain names verbatim"):
    assertEquals(
      SceneRef.byName(value = "  "),
      Left(ProtocolError(path = "sceneName", message = "Name must not be blank")),
    )
    assertEquals(
      SceneRef.byUuid(value = ""),
      Left(ProtocolError(path = "sceneUuid", message = "UUID must not be blank")),
    )
    assertEquals(
      InputRef.byName(value = ""),
      Left(ProtocolError(path = "inputName", message = "Name must not be blank")),
    )
    assertEquals(
      InputRef.byUuid(value = " \t "),
      Left(ProtocolError(path = "inputUuid", message = "UUID must not be blank")),
    )
    val scene = SceneRef.byName(value = " Main ").orFail
    assertEquals(scene.name, Field.Value(value = " Main "))
    assertEquals(scene.uuid, Field.Missing)
    val sceneUuid = SceneRef.byUuid(value = sceneId).orFail
    assertEquals(sceneUuid.name, Field.Missing)
    assertEquals(sceneUuid.uuid, Field.Value(value = sceneId))
    val input = InputRef.byName(value = "Microphone").orFail
    assertEquals(input.name, Field.Value(value = "Microphone"))
    assertEquals(input.uuid, Field.Missing)
    val inputUuid = InputRef.byUuid(value = "input-id").orFail
    assertEquals(inputUuid.name, Field.Missing)
    assertEquals(inputUuid.uuid, Field.Value(value = "input-id"))

  test("name and UUID references have value equality, hashing and a readable toString"):
    val scene = SceneRef.byName(value = "A").orFail
    assertEquals(scene, SceneRef.byName(value = "A").orFail)
    assertEquals(scene.hashCode, SceneRef.byName(value = "A").orFail.hashCode)
    assertNotEquals(scene, SceneRef.byUuid(value = "A").orFail)
    assertNotEquals[Any, Any](scene, "not a scene")
    assertEquals(scene.toString, "SceneRef(Value(A), Missing)")
    val input = InputRef.byName(value = "A").orFail
    assertEquals(input, InputRef.byName(value = "A").orFail)
    assertEquals(input.hashCode, InputRef.byName(value = "A").orFail.hashCode)
    assertNotEquals(input, InputRef.byUuid(value = "A").orFail)
    assertNotEquals[Any, Any](input, "not an input")
    assertEquals(input.toString, "InputRef(Value(A), Missing)")

  test("scene-item identifiers reject fractional and negative numbers without narrowing"):
    val notNonnegativeInteger = Left(ProtocolError(path = "sceneItemId", message = "Expected a nonnegative integer"))
    assertEquals(SceneItemId.from(value = BigDecimal(-1)), notNonnegativeInteger)
    assertEquals(SceneItemId.from(value = BigDecimal("1.5")), notNonnegativeInteger)
    assertEquals(SceneItemId.from(value = BigDecimal(0)).orFail.value, BigDecimal(0))
    val large = BigDecimal("100000000000000000000")
    assertEquals(SceneItemId.from(value = large).orFail.value, large)

  test("validated references build requests without conflicting name and UUID selectors"):
    val scene         = SceneRef.byUuid(value = sceneId).orFail
    val sceneRequests = Vector(
      scene.setProgram(),
      scene.setPreview(),
      scene.items,
      scene.findItem(sourceName = "Camera"),
      scene.findItem(sourceName = "Camera", searchOffset = Field.Value(value = BigDecimal(1))),
    )
    sceneRequests.foreach: request =>
      assertEquals(request.requestData.fields.get("sceneUuid"), Some(JsonValue.Str(value = sceneId)))
      assert(!request.requestData.fields.contains("sceneName"))
    val id = SceneItemId.from(value = BigDecimal(7)).orFail
    assertEquals(scene.show(item = id).sceneItemEnabled, true)
    assertEquals(scene.hide(item = id).sceneItemEnabled, false)
    assertEquals(scene.show(item = id).sceneItemId, BigDecimal(7))
    val input = InputRef.byName(value = "Camera").orFail
    Vector(input.settings, input.mute, input.unmute).foreach: request =>
      assertEquals(request.requestData.fields.get("inputName"), Some(JsonValue.Str(value = "Camera")))
      assert(!request.requestData.fields.contains("inputUuid"))
    assertEquals(input.mute.inputMuted, true)
    assertEquals(input.unmute.inputMuted, false)

  /** Registers the decode, missing, null and malformed-field tests for one model codec. */
  private def modelTests[A <: ObjectModel](name: String, codec: ValueCodec[A]): Unit =
    val fixture = fixtures.obj(name = name).orFail
    val valid   = fixture.obj(name = "valid").orFail
    val fields  = TestFixtures.fieldDescriptors(fixture = fixture)
    test(s"$name view validates fields and preserves the complete future payload"):
      val extended = valid.copy(fields = valid.fields.updated("futureSetting", JsonValue.Str(value = "preserved")))
      val model    = codec.decode(value = extended, path = "payload").orFail
      assertEquals(model.raw, extended)
      assertEquals(model.toJson, extended)
      assertEquals(codec.encode(value = model), extended)
      fields.foreach: field =>
        val getter = model.getClass.getMethod(field.string(name = "name").orFail)
        assert(getter.invoke(model) != null)
      assertEquals(
        codec.decode(value = JsonValue.Bool(value = false), path = "payload"),
        Left(ProtocolError(path = "payload", message = "Expected object")),
      )
    fields.foreach: field =>
      val key      = field.string(name = "name").orFail
      val optional = field.boolean(name = "optional").orFail
      test(s"$name.$key missing field compatibility"):
        val decoded = codec.decode(value = valid.copy(fields = valid.fields - key), path = "payload")
        assertEquals(decoded.isRight, optional)
        if optional then
          assertEquals(decoded.orFail.getClass.getMethod(key).invoke(decoded.orFail), Field.Missing)
        else assertEquals(decoded.failure.path, s"payload.$key")
      test(s"$name.$key explicit null"):
        val decoded =
          codec.decode(value = valid.copy(fields = valid.fields.updated(key, JsonValue.Null)), path = "payload")
        assertEquals(decoded.isRight, optional || field.boolean(name = "any").orFail)
        decoded match
          case Right(model) =>
            assertEquals(model.raw.fields(key), JsonValue.Null)
            if optional then assertEquals(model.getClass.getMethod(key).invoke(model), Field.Null)
          case Left(error) =>
            val path = s"payload.$key"
            assert(error.path == path || error.path.startsWith(s"$path.") || error.path.startsWith(s"$path["), error)
      if !field.boolean(name = "any").orFail then
        test(s"$name.$key malformed value is never treated as absent"):
          val wrong = JsonValue.Arr(value = Vector(JsonValue.Str(value = "wrong")))
          val error = codec
            .decode(value = valid.copy(fields = valid.fields.updated(key, wrong)), path = "payload")
            .swap
            .getOrElse(fail(message = s"Malformed $key was accepted"))
          assert(error.path == s"payload.$key" || error.path.startsWith(s"payload.$key["), error)
