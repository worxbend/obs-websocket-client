package com.worxbend.obs.websocket.client.examples

import munit.FunSuite

class CliConfigurationSuite extends FunSuite:
  test("configuration accepts explicit URL and password"):
    val config = CliConfiguration.fromCli(
      args        = Array("ws://example.test:4455"),
      environment = Map("OBS_WS_PASSWORD" -> "secret"),
    )
    assertEquals(config.uri, "ws://example.test:4455")
    assertEquals(config.passwordProvider.password(), Right(Some("secret")))

  test("configuration defaults to local OBS with no credentials"):
    val config = CliConfiguration.fromCli(args = Array.empty, environment = Map.empty)
    assertEquals(config.uri, "ws://localhost:4455")
    assertEquals(config.passwordProvider.password(), Right(None))

  test("configuration treats a blank password as absent"):
    val config = CliConfiguration.fromCli(args = Array.empty, environment = Map("OBS_WS_PASSWORD" -> "  "))
    assertEquals(config.passwordProvider.password(), Right(None))

  test("CLI output escapes C0, C1, DEL and bidirectional embedding and isolate characters"):
    val escapes = Vector(
      '\u0000' -> "\\u0000",
      '\u001f' -> "\\u001f",
      '\u007f' -> "\\u007f",
      '\u0080' -> "\\u0080",
      '\u009b' -> "\\u009b",
      '\u009f' -> "\\u009f",
      '\u202a' -> "\\u202a",
      '\u202e' -> "\\u202e",
      '\u2066' -> "\\u2066",
      '\u2069' -> "\\u2069",
    )
    for (char, escaped) <- escapes do
      assertEquals(CliConfiguration.printable(text = s"a${char}b"), s"a${escaped}b", clue(char.toInt))

  test("CLI output keeps printable text and characters just outside the escaped ranges"):
    for text <- Vector("OBS 32.0: 3 scenes", "\u2029", "\u2065", "\u206a", "\u00e9", "\ud83c\udfac")
    do assertEquals(CliConfiguration.printable(text = text), text)

  test("exitOnFailure keeps the JVM running when status is zero"):
    assertEquals(CliConfiguration.exitOnFailure(status = 0), ())
