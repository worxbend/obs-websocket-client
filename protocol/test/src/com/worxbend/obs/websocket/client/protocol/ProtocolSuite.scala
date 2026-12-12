package com.worxbend.obs.websocket.client.protocol

import com.worxbend.obs.websocket.client.protocol.TestFixtures.orFail
import munit.FunSuite
import com.github.plokhotnyuk.jsoniter_scala.core.{
  writeToString,
  JsonReader,
  JsonValueCodec,
  JsonWriter,
  JsonWriterException,
  ReaderConfig,
}
import com.worxbend.obs.websocket.client.protocol.requests.*
import java.nio.charset.StandardCharsets.UTF_8
import scala.language.implicitConversions

class ProtocolSuite extends FunSuite:
  private val malformedJsonMessage: String = "Malformed JSON"

  // Test vector from the official obs-websocket authentication guide.
  private val guidePassword: String  = "supersecretpassword"
  private val guideSalt: String      = "lM1GncleQOaCu9lT1yeUZhFYnqhsLLP1G5lAGo3ixaI="
  private val guideChallenge: String = "+IxH4CnCiqpX1rM9scsNynZzbOe4KhDeYcTNS3PDaeY="
  private val guideResponse: String  = "1Ct943GAT+6YQUUX47Ia/ncufilbe6+oD6lY+5kaCu4="

  test("wire JSON preserves decimal precision and unknown settings"):
    val text =
      """{"op":6,"d":{"requestId":"α","nested":{"fraction":0.123456789012345678901234567890,"huge":9223372036854775808},"list":[true,false,null,"x"]}}"""
    val decoded = Protocol.decode(text = text).orFail
    assertEquals(Protocol.decode(text = Protocol.encode(message = decoded)), Right(decoded))

  test("encode throws JsonWriterException on an unpaired UTF-16 surrogate"):
    val _ = intercept[JsonWriterException](
      Protocol.encode(message =
        WireMessage(op = 6, data = JsonObject(fields = Map("x" -> JsonValue.Str(value = "\uD800"))))
      )
    )

  /** `depth` arrays nested around `innermost` (an empty array by default), which sits at depth `depth`. */
  private def nestedArrays(depth: Int, innermost: JsonValue = JsonValue.Arr(value = Vector.empty)): JsonValue =
    (1 to depth).foldLeft(innermost)((inner, _) => JsonValue.Arr(value = Vector(inner)))

  test("encodeChecked rejects request data nested deeper than the encode limit"):
    val message = WireMessage(op = 6, data = JsonObject(fields = Map("requestData" -> nestedArrays(depth = 2000))))
    assertEquals(
      Protocol.encodeChecked(message = message),
      Left(ProtocolError(path = "$", message = "JSON nesting exceeds 1024")),
    )

  test("render accepts a value nested exactly to the encode limit"):
    assert(JsonValue.render(value = nestedArrays(depth = 1024)).startsWith("[" * 1025))
    val _ = intercept[JsonWriterException](JsonValue.render(value = nestedArrays(depth = 1025)))

  test("encodeChecked keeps the unpaired-surrogate message"):
    val message = WireMessage(op = 6, data = JsonObject(fields = Map("x" -> JsonValue.Str(value = "\uD800"))))
    assertEquals(
      Protocol.encodeChecked(message = message),
      Left(ProtocolError(path = "$", message = "String contains an unpaired UTF-16 surrogate")),
    )

  test("encodeChecked encodes valid messages and collapses unrecognized writer failures"):
    val message =
      WireMessage(op = 6, data = JsonObject(fields = Map("requestType" -> JsonValue.Str(value = "GetVersion"))))
    val encoded = Protocol.encodeChecked(message = message).orFail
    assertEquals(Protocol.decode(text = encoded), Right(message))
    val expected = ProtocolError(path = "$", message = "JSON value cannot be encoded")
    def writerException(message: String): JsonWriterException =
      val failingCodec: JsonValueCodec[Unit] = new JsonValueCodec[Unit]:
        def decodeValue(in: JsonReader, default: Unit): Unit       = ()
        def encodeValue(x:  Unit, out:           JsonWriter): Unit = out.encodeError(message)
        def nullValue: Unit                                        = ()
      intercept[JsonWriterException](writeToString(())(using failingCodec))
    assertEquals(JsonValue.encodeFailure(error = writerException(message = null)), expected)
    assertEquals(JsonValue.encodeFailure(error = writerException(message = "secret")), expected)

  test("malformed JSON never leaks its content"):
    List("secret", "{\"password\":\"secret\"", "[1,}", "{\"x\":1]", "[1}").foreach: input =>
      assertEquals(JsonValue.parse(text = input), Left(ProtocolError(path = "$", message = malformedJsonMessage)))

  test("structural policy violations report their fixed safe reason"):
    // The depth and numeric limits also guard allocation: they fail before building unbounded nesting or decimals.
    assertEquals(
      JsonValue.parse(text = "{\"x\":1,\"x\":2}"),
      Left(ProtocolError(path = "$", message = "duplicate JSON key")),
    )
    assertEquals(
      JsonValue.parse(text = "[" * 66 + "0" + "]" * 66),
      Left(ProtocolError(path = "$", message = "JSON nesting exceeds 64")),
    )
    assertEquals(
      JsonValue.parse(text = "9" * 309),
      Left(ProtocolError(path = "$", message = "value exceeds limit for number of digits")),
    )
    assertEquals(
      JsonValue.parse(text = "1e6179"),
      Left(ProtocolError(path = "$", message = "value exceeds limit for scale")),
    )

  test("structural limits accept values exactly at their boundary"):
    assertEquals(
      JsonValue.parse(text = "[" * 64 + "0" + "]" * 64),
      Right(nestedArrays(depth = 64, innermost = JsonValue.Num(value = BigDecimal(0)))),
    )
    assertEquals(JsonValue.parse(text = "[" * 65 + "]" * 65), Right(nestedArrays(depth = 64)))
    assertEquals(
      JsonValue.parse(text = "[" * 65 + "0" + "]" * 65),
      Left(ProtocolError(path = "$", message = "JSON nesting exceeds 64")),
    )
    // jsoniter's digit and scale limits are exclusive: 308 digits and scale 6178 are already rejected.
    assertEquals(JsonValue.parse(text = "9" * 307), Right(JsonValue.Num(value = BigDecimal("9" * 307))))
    assertEquals(
      JsonValue.parse(text = "9" * 308),
      Left(ProtocolError(path = "$", message = "value exceeds limit for number of digits")),
    )
    assertEquals(JsonValue.parse(text = "1e6177"), Right(JsonValue.Num(value = BigDecimal("1e6177"))))
    assertEquals(
      JsonValue.parse(text = "1e6178"),
      Left(ProtocolError(path = "$", message = "value exceeds limit for scale")),
    )

  test("decode failures from throwables with null or unrelated messages stay Malformed JSON"):
    assertEquals(
      JsonValue.decodeFailure(error = new RuntimeException()),
      ProtocolError(path            = "$", message = malformedJsonMessage),
    )
    assertEquals(
      JsonValue.decodeFailure(error = new RuntimeException("unrelated")),
      ProtocolError(path            = "$", message = malformedJsonMessage),
    )

  test("jsoniter's too-long string failure is the frame size limit"):
    assertEquals(
      JsonValue.decodeFailure(error =
        new RuntimeException("too long string exceeded 'maxCharBufSize', offset: 0x00000010")
      ),
      ProtocolError.SizeLimit,
    )

  test("wire envelope rejects malformed fields"):
    List(
      "[]"                            -> ProtocolError(path = "$", message = "Expected object"),
      "{}"                            -> ProtocolError(path = "$.op", message = "Required field is missing"),
      "{\"op\":1.5,\"d\":{}}"         -> ProtocolError(path = "$.op", message = "Expected 32-bit integer"),
      "{\"op\":2147483648,\"d\":{}}"  -> ProtocolError(path = "$.op", message = "Expected 32-bit integer"),
      "{\"op\":-2147483649,\"d\":{}}" -> ProtocolError(path = "$.op", message = "Expected 32-bit integer"),
      "{\"op\":1e400,\"d\":{}}"       -> ProtocolError(path = "$.op", message = "Expected 32-bit integer"),
      "{\"op\":6,\"d\":false}"        -> ProtocolError(path = "$.d", message = "Expected object"),
    ).foreach: (input, expected) =>
      assertEquals(Protocol.decode(text = input), Left(expected))

  test("wire envelope accepts whole-valued decimal and exponent opcodes"):
    List("{\"op\":6.0,\"d\":{}}", "{\"op\":6e0,\"d\":{}}").foreach: input =>
      assertEquals(Protocol.decode(text = input).map(_.op), Right(6))

  test("JSON byte limit counts UTF-8 bytes"):
    assertEquals(JsonValue.parse(text = "\"α\"", maxBytes = 3), Left(ProtocolError.SizeLimit))
    assertEquals(JsonValue.parse(text = "0", maxBytes = 0), Left(ProtocolError.SizeLimit))
    assertEquals(JsonValue.parse(text = "", maxBytes = 0), Left(ProtocolError.SizeLimit))
    assertEquals(JsonValue.parse(text = "1234", maxBytes = 3), Left(ProtocolError.SizeLimit))
    assertEquals(JsonValue.parse(text = "1234", maxBytes = 4), Right(JsonValue.Num(value = BigDecimal(1234))))
    assertEquals(JsonValue.parse(text = "\"α\"", maxBytes = 4), Right(JsonValue.Str(value = "α")))
    assertEquals(JsonValue.parse(text = "0", maxBytes = Int.MaxValue), Right(JsonValue.Num(value = BigDecimal(0))))

  test("a string past jsoniter's default char buffer parses under the frame byte limit"):
    val length = ReaderConfig.maxCharBufSize + 1
    JsonValue.parse(text = "\"" + ("a" * length) + "\"") match
      case Right(JsonValue.Str(value)) => assertEquals(value.length, length)
      case Left(error)                 => fail(error.message)
      case Right(other)                => fail(other.getClass.getSimpleName)

  test("nested decode failures report full dotted paths"):
    val nested   = JsonValue.parse(text = """{"op":6,"d":{"requestStatus":{"result":true,"code":"high"}}}""").orFail
    val envelope = ValueCodec.obj.decode(value = nested, path = "$").orFail
    val data     = envelope.obj(name = "d").orFail
    assertEquals(
      data.obj(name = "requestStatus").flatMap(_.int(name = "code")),
      Left(ProtocolError(path = "$.d.requestStatus.code", message = "Expected number")),
    )
    assertEquals(
      data.string(name = "missing"),
      Left(ProtocolError(path = "$.d.missing", message = "Required field is missing")),
    )
    val direct =
      JsonObject(fields =
        Map(
          "items" -> JsonValue.Arr(value =
            Vector(JsonObject(fields = Map("flag" -> JsonValue.Num(value = BigDecimal(1)))))
          )
        )
      )
    assertEquals(
      direct
        .required(name = "items", codec = ValueCodec.array(element = ValueCodec.obj))
        .flatMap(_.head.boolean(name = "flag")),
      Left(ProtocolError(path = "items[0].flag", message = "Expected boolean")),
    )

  test("nullable request field emits explicit null while omitted optional field stays absent"):
    val request = SetSceneSceneTransitionOverride(transitionName = Field.Null)
    assertEquals(request.requestData.fields, Map("transitionName" -> JsonValue.Null))
    assertEquals(SetSceneSceneTransitionOverride.decode(data = request.requestData), Right(request))

  test("required nullable response accepts null but rejects absence"):
    val fields =
      JsonObject(fields =
        Map("parameterValue" -> JsonValue.Null, "defaultParameterValue" -> JsonValue.Str(value = "default"))
      )
    assertEquals(
      GetProfileParameterResponse.decode(data = fields),
      Right(GetProfileParameterResponse(parameterValue = None, defaultParameterValue = Some("default"))),
    )
    assertEquals(
      GetProfileParameterResponse.decode(data = JsonObject.empty),
      Left(ProtocolError(path = "parameterValue", message = "Required field is missing")),
    )

  test("malformed known event is rejected while unknown event is preserved"):
    assertEquals(
      Event.decode(eventType = "CurrentProgramSceneChanged", data = JsonObject.empty),
      Left(ProtocolError(path = "sceneName", message = "Required field is missing")),
    )
    assertEquals(
      Event.decode(eventType = "FutureEvent", data = JsonObject.empty),
      Right(UnknownEvent(eventType = "FutureEvent", eventData = JsonObject.empty)),
    )

  test("optional string rejects explicit null"):
    assertEquals(JsonObject.empty.optionalString(name = "x"), Right(None))
    assertEquals(
      JsonObject(fields = Map("x" -> JsonValue.Str(value = "a"))).optionalString(name = "x"),
      Right(Some("a")),
    )
    assertEquals(
      JsonObject(fields = Map("x" -> JsonValue.Null)).optionalString(name = "x"),
      Left(ProtocolError(path = "x", message = "Expected string")),
    )

  test("UTF-8 authentication matches independently computed vector"):
    assertEquals(
      Authentication.compute(
        password  = "päss🔒".getBytes(UTF_8),
        salt      = "salt",
        challenge = "challenge",
      ),
      "hRPwuZ1gatdRB2rztwbomuiw2cq2/yH+EroCZA5oLdo=",
    )

  test("request validation rejects unsupported explicit null before sending"):
    assertEquals(
      SetCurrentProgramScene(sceneName = Field.Null).validate,
      Left(ProtocolError(path = "sceneName", message = "Expected string")),
    )
    assert(SetCurrentProgramScene(sceneName = Field.Value(value = "main")).validate.isRight)
    assertEquals(RawRequest(requestType = "NewRequest").requestData, JsonObject.empty)

  test("a plain value converts to a supplied optional field"):
    val field: Field[String] = "Studio"
    assertEquals(field, Field.Value(value = "Studio"))
    assertEquals(SetCurrentProgramScene(sceneName = "Studio").sceneName, Field.Value(value = "Studio"))

  test("official authentication-guide inputs match independent SHA-256 calculation"):
    assertEquals(
      Authentication.compute(
        password  = guidePassword.getBytes(UTF_8),
        salt      = guideSalt,
        challenge = guideChallenge,
      ),
      guideResponse,
    )

  test("authentication leaves the caller-owned password bytes unchanged"):
    val password = guidePassword.getBytes(UTF_8)
    val before   = password.toVector
    val first    = Authentication.compute(password = password, salt = guideSalt, challenge = guideChallenge)
    assertEquals(password.toVector, before)
    assertEquals(first, guideResponse)
    assertEquals(Authentication.compute(password = password, salt = guideSalt, challenge = guideChallenge), first)

  test("numbers beyond DECIMAL128 retain every digit rather than silently rounding"):
    val literals = List(
      "12345678901234567890123456789012345678901234567890",
      "0.12345678901234567890123456789012345678901234567890",
      "12345678901234567890123456789012345678901234567890e-100",
    )
    literals.foreach: literal =>
      JsonValue.parse(text = literal).orFail match
        case decoded: JsonValue.Num =>
          assertEquals(decoded.value.bigDecimal.compareTo(new java.math.BigDecimal(literal)), 0)
          assertEquals(JsonValue.parse(text = JsonValue.render(value = decoded)), Right(decoded))
        case other => fail(s"expected Num, got ${other.getClass.getSimpleName}")

  test("array decode keeps order and reports the first failing element"):
    val codec = ValueCodec.array(element = ValueCodec.string)
    val good  = JsonValue.Arr(value = Vector(JsonValue.Str(value = "a"), JsonValue.Str(value = "b")))
    assertEquals(codec.decode(value = good, path = "xs"), Right(Vector("a", "b")))
    val bad = JsonValue.Arr(value = Vector(JsonValue.Str(value = "a"), JsonValue.Null, JsonValue.Bool(value = true)))
    assertEquals(
      codec.decode(value = bad, path = "xs"),
      Left(ProtocolError(path = "xs[1]", message = "Expected string")),
    )
    assertEquals(codec.decode(value = JsonValue.Arr(value = Vector.empty), path = "xs"), Right(Vector.empty))

  test("jsonArray codec round-trips undecoded arrays and rejects non-arrays"):
    val elements = Vector(JsonValue.Str(value = "a"), JsonValue.Bool(value = true))
    val encoded  = ValueCodec.jsonArray.encode(value = elements)
    assertEquals(encoded, JsonValue.Arr(value = elements))
    assertEquals(ValueCodec.jsonArray.decode(value = encoded, path = "xs"), Right(elements))
    assertEquals(
      ValueCodec.jsonArray.decode(value = JsonValue.Str(value = "x"), path = "xs"),
      Left(ProtocolError(path = "xs", message = "Expected array")),
    )
    assertEquals(
      JsonObject(fields = Map("items" -> JsonValue.Bool(value = false))).array(name = "items"),
      Left(ProtocolError(path = "items", message = "Expected array")),
    )

  test("scalar and nested array codecs preserve order, round-trip, and exact failure paths"):
    val numCodec = ValueCodec.array(element = ValueCodec.number)
    val nums     = Vector(BigDecimal(1), BigDecimal(2.5))
    assertEquals(numCodec.decode(value = numCodec.encode(value = nums), path = "ns"), Right(nums))
    assertEquals(
      numCodec.decode(
        value = JsonValue.Arr(value = Vector(JsonValue.Num(value = BigDecimal(1)), JsonValue.Str(value = "x"))),
        path  = "ns",
      ),
      Left(ProtocolError(path = "ns[1]", message = "Expected number")),
    )

    val boolCodec = ValueCodec.array(element = ValueCodec.boolean)
    val bools     = Vector(true, false)
    assertEquals(boolCodec.decode(value = boolCodec.encode(value = bools), path = "bs"), Right(bools))
    assertEquals(
      boolCodec.decode(
        value = JsonValue.Arr(value = Vector(JsonValue.Bool(value = true), JsonValue.Num(value = BigDecimal(0)))),
        path  = "bs",
      ),
      Left(ProtocolError(path = "bs[1]", message = "Expected boolean")),
    )

    val jsonListCodec = ValueCodec.array(element = ValueCodec.json)
    val rawValues     = Vector(JsonValue.Null, JsonValue.Str(value = "ok"))
    assertEquals(jsonListCodec.decode(value = jsonListCodec.encode(value = rawValues), path = "js"), Right(rawValues))

    val jsonMatrixCodec = ValueCodec.array(element = ValueCodec.jsonArray)
    val rows            = Vector(Vector(JsonValue.Num(value = BigDecimal(1))), Vector.empty)
    assertEquals(jsonMatrixCodec.decode(value = jsonMatrixCodec.encode(value = rows), path = "ja"), Right(rows))
    assertEquals(
      jsonMatrixCodec.decode(
        value = JsonValue.Arr(value = Vector(JsonValue.Arr(value = Vector.empty), JsonValue.Null)),
        path  = "ja",
      ),
      Left(ProtocolError(path = "ja[1]", message = "Expected array")),
    )

    val matrixCodec = ValueCodec.array(element = numCodec)
    val matrix      = Vector(Vector(BigDecimal(1), BigDecimal(2)), Vector.empty)
    assertEquals(matrixCodec.decode(value = matrixCodec.encode(value = matrix), path = "m"), Right(matrix))
    assertEquals(
      matrixCodec.decode(value = JsonValue.Null, path = "m"),
      Left(ProtocolError(path = "m", message = "Expected array")),
    )
    assertEquals(
      matrixCodec.decode(
        value = JsonValue.Arr(value = Vector(JsonValue.Arr(value = Vector.empty), JsonValue.Null)),
        path  = "m",
      ),
      Left(ProtocolError(path = "m[1]", message = "Expected array")),
    )
    assertEquals(
      matrixCodec.decode(
        value = JsonValue.Arr(value =
          Vector(
            JsonValue.Arr(value = Vector(JsonValue.Num(value = BigDecimal(0)))),
            JsonValue.Arr(value =
              Vector(
                JsonValue.Num(value = BigDecimal(1)),
                JsonValue.Num(value = BigDecimal(2)),
                JsonValue.Str(value = "bad"),
              )
            ),
          )
        ),
        path = "m",
      ),
      Left(ProtocolError(path = "m[1][2]", message = "Expected number")),
    )

    val cubeCodec =
      ValueCodec.array(element = ValueCodec.array(element = ValueCodec.array(element = ValueCodec.string)))
    val cubeBad = JsonValue.Arr(value =
      Vector(
        JsonValue.Arr(value =
          Vector(
            JsonValue.Arr(value = Vector(JsonValue.Str(value = "ok"))),
            JsonValue.Arr(value = Vector(JsonValue.Str(value = "ok"), JsonValue.Bool(value = false))),
          )
        )
      )
    )
    assertEquals(
      cubeCodec.decode(value = cubeBad, path = "cube"),
      Left(ProtocolError(path = "cube[0][1][1]", message = "Expected string")),
    )

    val objMatrixCodec = ValueCodec.array(element = ValueCodec.array(element = ValueCodec.obj))
    val objMatrix      = JsonValue.Arr(value =
      Vector(
        JsonValue.Arr(value =
          Vector(
            JsonObject(fields = Map("flag" -> JsonValue.Bool(value = true))),
            JsonObject(fields = Map("flag" -> JsonValue.Num(value = BigDecimal(1)))),
          )
        )
      )
    )
    assertEquals(
      objMatrixCodec.decode(value = objMatrix, path = "matrix").flatMap(_(0)(1).boolean(name = "flag")),
      Left(ProtocolError(path = "matrix[0][1].flag", message = "Expected boolean")),
    )
