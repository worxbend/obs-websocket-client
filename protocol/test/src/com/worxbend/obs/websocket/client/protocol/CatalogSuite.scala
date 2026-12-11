package com.worxbend.obs.websocket.client.protocol

import com.worxbend.obs.websocket.client.protocol.TestFixtures.orFail
import munit.FunSuite

class CatalogSuite extends FunSuite:
  private val fixtures = TestFixtures.catalog

  private def decode(kind: String, name: String, data: JsonObject): Either[ProtocolError, JsonObject] = kind match
    case "request" =>
      Catalog
        .decodeRequest(name = name, data = data)
        .map: request =>
          assertEquals(request.requestType, name)
          request.requestData
    case "response" => Catalog.roundTripResponse(name = name, data = data)
    case "event"    =>
      Event
        .decode(eventType = name, data = data)
        .map: event =>
          assertEquals(event.eventType, name)
          event.eventData
    case other => fail(message = s"Unknown fixture kind $other")

  private def replaceField(data: JsonObject, path: String, value: Option[JsonValue]): JsonObject =
    val parts = path.split("\\.", 2)
    if parts.length == 1 then
      data.copy(fields = value match
        case Some(replacement) => data.fields.updated(path, replacement)
        case None              => data.fields - path)
    else
      data.copy(fields =
        data.fields.updated(
          parts(0),
          replaceField(data = data.obj(name = parts(0)).orFail, path = parts(1), value = value),
        )
      )

  /** Fixture objects decode in the `valid` context, so field errors are reported under that prefix. */
  private def fieldPath(fieldName: String): String = s"valid.$fieldName"

  private def namesField(path: String, fieldName: String): Boolean =
    val expected = fieldPath(fieldName = fieldName)
    path == expected || path.startsWith(s"$expected[") || path.startsWith(s"$expected.")

  fixtures.foreach: fixture =>
    val kind   = fixture.string(name = "kind").orFail
    val name   = fixture.string(name = "name").orFail
    val valid  = fixture.obj(name = "valid").orFail
    val fields = TestFixtures.fieldDescriptors(fixture = fixture)
    test(s"$kind $name valid fixture and unknown-field compatibility"):
      assertEquals(decode(kind = kind, name = name, data = valid), Right(valid))
      val extended = valid.copy(fields = valid.fields.updated("futureField", JsonValue.Bool(value = true)))
      assertEquals(decode(kind = kind, name = name, data = extended), Right(valid))
    fields.foreach: field =>
      val fieldName = field.string(name = "name").orFail
      val optional  = field.boolean(name = "optional").orFail
      val nullable  = field.boolean(name = "nullable").orFail
      val any       = field.string(name = "type").orFail == "Any"
      val topLevel  = !fieldName.contains('.')
      test(s"$kind $name.$fieldName omission"):
        val missing = replaceField(data = valid, path = fieldName, value = None)
        val decoded = decode(kind = kind, name = name, data = missing)
        if optional then
          if topLevel then assertEquals(decoded, Right(missing))
          else assert(decoded.isRight, decoded)
        else
          assertEquals(
            decoded,
            Left(ProtocolError(path = fieldPath(fieldName = fieldName), message = "Required field is missing")),
          )
      test(s"$kind $name.$fieldName nullability"):
        val nulled = replaceField(data = valid, path = fieldName, value = Some(JsonValue.Null))
        decode(kind = kind, name = name, data = nulled) match
          case Right(decoded) =>
            assert(nullable || any, s"Null $fieldName was accepted")
            if topLevel then assertEquals(decoded, nulled)
          case Left(error) =>
            assert(!(nullable || any), error)
            assert(namesField(path = error.path, fieldName = fieldName), error)
      if !any then
        test(s"$kind $name.$fieldName malformed type"):
          val invalid =
            replaceField(
              data  = valid,
              path  = fieldName,
              value = Some(JsonValue.Arr(value = Vector(JsonValue.Bool(value = false)))),
            )
          val error = decode(kind = kind, name = name, data = invalid).swap
            .getOrElse(fail(message = s"Malformed $fieldName was accepted"))
          assert(namesField(path = error.path, fieldName = fieldName), error)

  test("all request response instance decoders match registry"):
    TestFixtures.catalogOf(kind = "request")
      .foreach: fixture =>
        val name     = fixture.string(name = "name").orFail
        val request  = Catalog.decodeRequest(name = name, data = fixture.obj(name = "valid").orFail).orFail
        val response = TestFixtures.catalogFixture(kind = "response", name = name)
        assert(request.decodeResponse(data = response.obj(name = "valid").orFail).isRight)

  test("catalog counts match the pinned schema provenance"):
    // Counts recorded in protocol-spec/provenance.json for the pinned schema revision.
    val requests = TestFixtures.catalogOf(kind = "request")
    val events   = TestFixtures.catalogOf(kind = "event")
    assertEquals(requests.size, 147)
    assertEquals(events.size, 60)
    assertEquals(Catalog.requestNames.size, requests.size)
    events.foreach: fixture =>
      val name    = fixture.string(name = "name").orFail
      val decoded = Event.decode(eventType = name, data = fixture.obj(name = "valid").orFail).orFail
      assert(!decoded.isInstanceOf[UnknownEvent], s"$name must decode to a generated event type")
    val pinnedEnums =
      List(
        "EventSubscription",
        "RequestBatchExecutionType",
        "RequestStatus",
        "ObsOutputState",
        "ObsMediaInputAction",
        "WebSocketCloseCode",
        "WebSocketOpCode",
      )
    assertEquals(
      pinnedEnums.map(name => Class.forName(s"com.worxbend.obs.websocket.client.protocol.enums.$name").getSimpleName),
      pinnedEnums,
    )

  test("raw request and unknown response preserve data"):
    val data    = JsonObject(fields = Map("future" -> JsonValue.Num(value = BigDecimal(1))))
    val request = Catalog.decodeRequest(name = "Future", data = data).orFail
    assertEquals(request.requestType, "Future")
    assertEquals(request.requestData, data)
    assert(request.decodeResponse(data = data) == Right(data))
    assertEquals(Catalog.roundTripResponse(name = "Future", data = data), Right(data))

  test("requests built with all-default fields encode none of the optional keys"):
    // The contract defaults = omission: every generated baseline omits its optional keys on the wire.
    val optionalByName = TestFixtures.catalogOf(kind = "request")
      .map: fixture =>
        fixture.string(name = "name").orFail -> TestFixtures.optionalFieldNames(fixture = fixture)
      .toMap
    assertEquals(Catalog.minimalRequests.size, optionalByName.size)
    Catalog.minimalRequests.foreach: request =>
      val optionalKeys = optionalByName(request.requestType)
      assert(
        request.requestData.fields.keySet.intersect(optionalKeys).isEmpty,
        s"${request.requestType} encodes omitted default fields",
      )

  test("omitted optional fields stay absent when decoded requests are re-encoded"):
    // Defaults mean omission: a request decoded without its optional keys encodes none of them.
    TestFixtures.catalogOf(kind = "request")
      .foreach: fixture =>
        val name         = fixture.string(name = "name").orFail
        val valid        = fixture.obj(name = "valid").orFail
        val optionalKeys = TestFixtures.optionalFieldNames(fixture = fixture)
        val stripped     = valid.copy(fields = valid.fields -- optionalKeys)
        val request      = Catalog.decodeRequest(name = name, data = stripped).orFail
        assert(
          request.requestData.fields.keySet.intersect(optionalKeys).isEmpty,
          s"$name re-encodes omitted optional fields",
        )

  test("generated enum constants retain published values and admit unknowns"):
    import enums.*
    assertEquals(EventSubscription.All.value, 4095L)
    assertEquals(RequestBatchExecutionType.SerialRealtime.value, 0L)
    assertEquals(RequestStatus.Success.value, 100L)
    assertEquals(WebSocketOpCode.Hello.value, 0L)
    assertEquals(WebSocketCloseCode.AuthenticationFailed.value, 4009L)
    assertEquals(ObsOutputState.OBS_WEBSOCKET_OUTPUT_STARTED.value, "OBS_WEBSOCKET_OUTPUT_STARTED")
    assertEquals(
      ObsMediaInputAction.OBS_WEBSOCKET_MEDIA_INPUT_ACTION_PLAY.value,
      "OBS_WEBSOCKET_MEDIA_INPUT_ACTION_PLAY",
    )
    assertEquals(RequestStatus(value = 9999).value, 9999L)
