package com.worxbend.obs.websocket.client.protocol

import com.worxbend.obs.websocket.client.protocol.workflows.*
import com.worxbend.obs.websocket.client.protocol.requests.GetSourceScreenshotResponse
import java.nio.ByteBuffer
import java.util.Base64
import com.worxbend.obs.websocket.client.protocol.TestFixtures.{failure, orFail}
import munit.FunSuite

class WorkflowSuite extends FunSuite:
  private val threeByteScreenshot: String = "data:image/png;base64,AQID"

  private def imageDataError(message: String): Left[ProtocolError, Nothing] =
    Left(ProtocolError(path = "imageData", message = message))

  private def window(
    x:           Int = 0,
    y:           Int = 0,
    width:       Int = 1,
    height:      Int = 1,
    screen:      Int = 0,
    screenWidth: Int = 100,
  ): Either[ProtocolError, ProjectorGeometry] =
    ProjectorGeometry.window(x = x, y = y, width = width, height = height, screen = screen, screenWidth = screenWidth)

  test("screenshot decoding retains MIME and immutable compressed bytes"):
    val screenshot = Screenshot.decode(dataUri = threeByteScreenshot).orFail
    assertEquals(screenshot.mediaType, "image/png")
    assertEquals(screenshot.bytes, Vector[Byte](1, 2, 3))
    assertEquals(
      Screenshot
        .fromResponse(response = GetSourceScreenshotResponse(imageData = "data:image/jpeg;base64,AQ=="))
        .orFail
        .bytes,
      Vector[Byte](1),
    )

  test("screenshot byte array accessor returns a defensive copy and decodes compare by value"):
    val screenshot = Screenshot.decode(dataUri = threeByteScreenshot).orFail
    val copy       = screenshot.toByteArray
    assertEquals(screenshot.bytes, copy.toVector)
    copy(0) = 9
    assertEquals(screenshot.toByteArray.toVector, Vector[Byte](1, 2, 3))
    val again = Screenshot.decode(dataUri = threeByteScreenshot).orFail
    assertEquals(screenshot, again)
    assertEquals(screenshot.hashCode, again.hashCode)
    assertEquals(screenshot.toString, "Screenshot(image/png, 3 bytes)")

  test("screenshot decoding rejects malformed headers without echoing data"):
    Vector("secret", ("x" * 129) + ",secret", "data:text/plain;base64,c2VjcmV0", "data:image/png,c2VjcmV0").foreach:
      value =>
        val error = Screenshot.decode(dataUri = value).failure
        assertEquals(error.path, "imageData")
        assert(!error.message.contains("secret"))

  test("screenshot decoding validates base64 and nonempty content"):
    assertEquals(
      Screenshot.decode(dataUri = "data:image/png;base64,!"),
      imageDataError(message    = "Invalid base64 image data"),
    )
    assertEquals(Screenshot.decode(dataUri = "data:image/png;base64,"), imageDataError(message = "Image data is empty"))

  test("screenshot decoding enforces decoded and encoded allocation limits"):
    assertEquals(
      Screenshot.decode(dataUri = threeByteScreenshot, maxBytes = 0),
      Left(ProtocolError(path = "maxBytes", message = "Must be positive")),
    )
    val overLimit = imageDataError(message = "Image exceeds configured byte limit")
    assertEquals(Screenshot.decode(dataUri = "data:image/png;base64,AQIDAQID", maxBytes = 1), overLimit)
    assertEquals(Screenshot.decode(dataUri = threeByteScreenshot, maxBytes = 1), overLimit)
    assertEquals(
      Screenshot
        .fromResponse(response = GetSourceScreenshotResponse(imageData = "data:image/png;base64,AQ=="), maxBytes = 1)
        .orFail
        .bytes,
      Vector[Byte](1),
    )

  test("projector geometry matches Qt big endian 3.0 framing and inclusive rectangles"):
    val geometry =
      ProjectorGeometry.window(x = -100, y = 20, width = 640, height = 480, screen = 1, screenWidth = 1920).orFail
    val raw = Base64.getDecoder.decode(geometry.base64)
    assertEquals(raw.length, 66)
    val data = ByteBuffer.wrap(raw)
    assertEquals(data.getInt(), 0x01d9d0cb)
    assertEquals(data.getShort(), 3.toShort)
    assertEquals(data.getShort(), 0.toShort)
    def rectangle(): Vector[Int] = Vector.fill(4)(data.getInt())
    assertEquals(rectangle(), Vector(-100, 20, 539, 499))
    assertEquals(rectangle(), Vector(-100, 20, 539, 499))
    assertEquals(data.getInt(), 1)
    assertEquals(data.get(), 0.toByte)
    assertEquals(data.get(), 0.toByte)
    assertEquals(data.getInt(), 1920)
    assertEquals(rectangle(), Vector(-100, 20, 539, 499))

  test("projector geometry rejects invalid dimensions screens and coordinate overflow"):
    val dimensions = Left(ProtocolError(path = "geometry", message = "Dimensions must be positive"))
    val screen   = Left(ProtocolError(path = "screen", message = "Screen index must be nonnegative and width positive"))
    val overflow = Left(ProtocolError(path = "geometry", message = "Rectangle exceeds signed 32-bit coordinates"))
    assertEquals(window(width = 0), dimensions)
    assertEquals(window(height = 0), dimensions)
    assertEquals(window(screen = -1), screen)
    assertEquals(window(screenWidth = 0), screen)
    assertEquals(window(x = Int.MaxValue, width = 2), overflow)
    assertEquals(window(y = Int.MaxValue, height = 2), overflow)
    val _ = window(x = Int.MinValue, y = Int.MinValue).orFail
    val _ = window(x = Int.MaxValue, width = 1).orFail
    val _ = window(y = Int.MaxValue - 1, height = 2).orFail

  test("volume units convert amplitude with 20 log10 and choose exactly one wire unit"):
    val input = InputRef.byName(value = "Mic").orFail
    val db    = Decibels(value = BigDecimal(-20)).orFail
    assertEquals(db.multiplier.value, BigDecimal("0.1"))
    assertEquals(db.multiplier.decibels.orFail.value, BigDecimal(-20))
    val request = db.set(input = input)
    assertEquals(request.inputVolumeDb, Field.Value(value = BigDecimal(-20)))
    assertEquals(request.inputVolumeMul, Field.Missing)
    val linear = VolumeMultiplier(value = BigDecimal(1)).orFail.set(input = input)
    assertEquals(linear.inputVolumeDb, Field.Missing)
    assertEquals(linear.inputVolumeMul, Field.Value(value = BigDecimal(1)))

  test("volume constructors and conversion enforce different OBS unit limits"):
    Vector(BigDecimal(-101), BigDecimal(27)).foreach: value =>
      assertEquals(
        Decibels(value = value),
        Left(ProtocolError(path = "inputVolumeDb", message = "Must be between -100 and 26")),
      )
    Vector(BigDecimal(-1), BigDecimal(21)).foreach: value =>
      assertEquals(
        VolumeMultiplier(value = value),
        Left(ProtocolError(path = "inputVolumeMul", message = "Must be between 0 and 20")),
      )
    assertEquals(Decibels(value = BigDecimal(-100)).orFail.value, BigDecimal(-100))
    assert(Decibels(value = BigDecimal(26)).orFail.multiplier.value < 20)
    assertEquals(
      VolumeMultiplier(value = BigDecimal(0)).orFail.decibels,
      Left(ProtocolError(path = "inputVolumeMul", message = "Silence has no finite decibel value")),
    )
    assertEquals(
      VolumeMultiplier(value = BigDecimal("1e-1000")).orFail.decibels,
      Left(ProtocolError(path = "inputVolumeMul", message = "Volume is below the supported decibel range")),
    )
    assertEquals(VolumeMultiplier(value = BigDecimal("0.00001")).orFail.decibels.orFail.value, BigDecimal(-100))
    assertEquals(
      VolumeMultiplier(value = BigDecimal("0.0000099")).orFail.decibels,
      Left(ProtocolError(path = "inputVolumeMul", message = "Volume is below the supported decibel range")),
    )
    assertEquals(Decibels(value = BigDecimal(-100)).orFail.multiplier.decibels.orFail.value, BigDecimal(-100))

  test("multiplier conversion saturates at the documented 26 dB ceiling at the top of its range"):
    val ceiling = VolumeMultiplier(value = BigDecimal(20)).orFail.decibels.orFail
    assertEquals(ceiling.value, BigDecimal(26))
    val justBelow = VolumeMultiplier(value = BigDecimal("19.9")).orFail.decibels.orFail.value
    assert(justBelow < BigDecimal(26))
    assert(justBelow > BigDecimal(25))
    val unity = VolumeMultiplier(value = BigDecimal(1)).orFail.decibels.orFail
    assertEquals(unity.value, BigDecimal(0))
    assertEquals(Decibels(value = BigDecimal(26)).orFail.value, BigDecimal(26))
    assertEquals(
      Decibels(value = BigDecimal("26.01")),
      Left(ProtocolError(path = "inputVolumeDb", message = "Must be between -100 and 26")),
    )

  test("browser patches use current OBS keys and overlay preserves unrelated settings"):
    val patch = BrowserInputSettings
      .remote(url = "https://example.com")
      .orFail
      .withSize(width = 1280, height = 720)
      .orFail
      .withFrameRate(fps = 60)
      .orFail
      .withCss(css = "body { color: red; }")
      .shutdownWhenHidden
      .restartWhenActive
    assertEquals(patch.toJson.fields("is_local_file"), JsonValue.Bool(value = false))
    assertEquals(patch.toJson.fields("width"), JsonValue.Num(value = BigDecimal(1280)))
    assertEquals(patch.toJson.fields("fps_custom"), JsonValue.Bool(value = true))
    val merged =
      patch.mergeInto(existing =
        JsonObject(fields =
          Map("future" -> JsonValue.Str(value = "preserved"), "width" -> JsonValue.Num(value = BigDecimal(1)))
        )
      )
    assertEquals(merged.fields("future"), JsonValue.Str(value = "preserved"))
    assertEquals(merged.fields("width"), JsonValue.Num(value = BigDecimal(1280)))
    val request = patch.set(input = InputRef.byUuid(value = "uuid").orFail)
    assertEquals(request.overlay, Field.Value(value = true))
    assertEquals(request.inputSettings, patch.toJson)
    assertEquals(request.inputUuid, Field.Value(value = "uuid"))

  test("browser local and empty patches provide explicit lifecycle controls"):
    val patch =
      BrowserInputSettings.local(path = "/tmp/page.html").orFail.keepRunningWhenHidden.keepPageWhenActive
    assertEquals(patch.toJson.fields("is_local_file"), JsonValue.Bool(value = true))
    assertEquals(patch.toJson.fields("local_file"), JsonValue.Str(value = "/tmp/page.html"))
    assertEquals(patch.toJson.fields("shutdown"), JsonValue.Bool(value = false))
    assertEquals(patch.toJson.fields("restart_when_active"), JsonValue.Bool(value = false))
    assertEquals(BrowserInputSettings.empty.toJson, JsonObject.empty)

  test("browser settings reject empty locations nonpositive dimensions and frame rates"):
    val blank = "Location must not be blank"
    assertEquals(BrowserInputSettings.remote(url = " "), Left(ProtocolError(path = "browser.url", message = blank)))
    assertEquals(
      BrowserInputSettings.local(path = ""),
      Left(ProtocolError(path = "browser.local_file", message = blank)),
    )
    val size = Left(ProtocolError(path = "browser.size", message = "Dimensions must be positive"))
    assertEquals(BrowserInputSettings.empty.withSize(width = 0, height = 1), size)
    assertEquals(BrowserInputSettings.empty.withSize(width = 1, height = 0), size)
    assertEquals(
      BrowserInputSettings.empty.withFrameRate(fps = 0),
      Left(ProtocolError(path = "browser.fps", message = "Frame rate must be positive")),
    )

  test("validated workflow values compare structurally"):
    def assertStructural[A](first: A, second: A): Unit =
      assertEquals(first, second)
      assertEquals(first.hashCode, second.hashCode)
    assertStructural(
      first  = Decibels(value = BigDecimal(-6)).orFail,
      second = Decibels(value = BigDecimal(-6)).orFail,
    )
    assertStructural(
      first  = VolumeMultiplier(value = BigDecimal("0.5")).orFail,
      second = VolumeMultiplier(value = BigDecimal("0.5")).orFail,
    )
    assertStructural(
      first  = BrowserInputSettings.empty.withCss(css = "body{}"),
      second = BrowserInputSettings.empty.withCss(css = "body{}"),
    )
    assertStructural(
      first  = ProjectorGeometry.window(x = 0, y = 0, width = 1, height = 1, screen = 0, screenWidth = 1).orFail,
      second = ProjectorGeometry.window(x = 0, y = 0, width = 1, height = 1, screen = 0, screenWidth = 1).orFail,
    )
    assertNotEquals(Decibels(value = BigDecimal(-6)).orFail, Decibels(value = BigDecimal(-7)).orFail)
    assertNotEquals(
      VolumeMultiplier(value = BigDecimal("0.5")).orFail,
      VolumeMultiplier(value = BigDecimal("0.6")).orFail,
    )
    assertNotEquals(BrowserInputSettings.empty.withCss(css = "a{}"), BrowserInputSettings.empty.withCss(css = "b{}"))
    assertNotEquals(window(x = 0).orFail, window(x = 1).orFail)
    assertNotEquals(
      Screenshot.decode(dataUri = "data:image/jpeg;base64,AQID").orFail,
      Screenshot.decode(dataUri = threeByteScreenshot).orFail,
    )
    assertNotEquals(
      Screenshot.decode(dataUri = "data:image/png;base64,AQIE").orFail,
      Screenshot.decode(dataUri = threeByteScreenshot).orFail,
    )
    assertEquals(Decibels(value = BigDecimal(-6)).orFail.toString, "Decibels(-6)")
    val mul      = VolumeMultiplier(value = BigDecimal("0.5")).orFail
    val browser  = BrowserInputSettings.empty.withCss(css = "body{}")
    val geometry = window(x = 0).orFail
    assertEquals(mul.toString, "VolumeMultiplier(0.5)")
    assertEquals(browser.toString, s"BrowserInputSettings(${browser.toJson})")
    assertEquals(geometry.toString, s"ProjectorGeometry(${geometry.base64})")
    assertNotEquals[Any, Any](Decibels(value = BigDecimal(-6)).orFail, "not decibels")
    assertNotEquals[Any, Any](mul, "not multiplier")
    assertNotEquals[Any, Any](browser, "not browser settings")
    assertNotEquals[Any, Any](geometry, "not geometry")
    assertNotEquals[Any, Any](Screenshot.decode(dataUri = threeByteScreenshot).orFail, "not screenshot")
