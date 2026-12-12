package com.worxbend.obs.websocket.client.transport

import com.worxbend.obs.websocket.client.{rightValue, ObsError}
import munit.FunSuite

class HandshakeHeadersSuite extends FunSuite:
  private val testHeaderName: String = "X-Test"

  test("upgrade headers accept HTTP token names and visible ASCII values"):
    val headers = HandshakeHeaders.create(entries = Vector("Authorization" -> "Bearer secret", "X-Trace" -> "\tvalue"))
    assertEquals(headers.rightValue.entries.size, 2)
    assertEquals(headers.rightValue.toString, "HandshakeHeaders(<redacted>)")
    assertEquals(HandshakeHeaders.empty.entries, Vector.empty)

  test("upgrade headers compare by entries and keep equal hash codes"):
    val entries = Vector("Authorization" -> "Bearer secret", testHeaderName -> "value")
    val first   = HandshakeHeaders.create(entries = entries)
    val second  = HandshakeHeaders.create(entries = entries)
    val other   = HandshakeHeaders.create(entries = Vector(testHeaderName -> "other"))
    assertEquals(first, second)
    assertEquals(first.map(_.hashCode), second.map(_.hashCode))
    assertNotEquals(first, other)
    assert(!HandshakeHeaders.empty.equals(that = "not-headers"))

  test("upgrade headers reject injection, invalid names, and reserved handshake fields"):
    val invalid = Vector(
      ""                       -> "value",
      "Bad Name"               -> "value",
      testHeaderName           -> "secret\r\nInjected: true",
      testHeaderName           -> "secret\u0000",
      testHeaderName           -> "secret\u007f",
      testHeaderName           -> "é",
      "Connection"             -> "upgrade",
      "Upgrade"                -> "websocket",
      "HOST"                   -> "other.example",
      "Content-Length"         -> "0",
      "Transfer-Encoding"      -> "chunked",
      "Expect"                 -> "100-continue",
      "Sec-WebSocket-Protocol" -> "other",
    )
    invalid.foreach: entry =>
      assertEquals(
        HandshakeHeaders.create(entries = Vector(entry)),
        Left(ObsError.InvalidConfiguration(message = "Invalid or reserved WebSocket handshake header")),
      )
