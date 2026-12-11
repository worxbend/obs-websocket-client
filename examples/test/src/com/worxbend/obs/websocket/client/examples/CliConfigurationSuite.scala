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
