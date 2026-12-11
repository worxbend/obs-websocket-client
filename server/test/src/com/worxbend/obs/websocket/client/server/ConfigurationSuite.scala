package com.worxbend.obs.websocket.client.server

import com.typesafe.config.ConfigFactory
import pureconfig.ConfigSource

class ConfigurationSuite extends munit.FunSuite:
  private def source(host: String = "127.0.0.1", port: String = "8080", url: String = "ws://localhost:4455") =
    ConfigSource.string(s"""http { host = "$host", port = $port }, obs { url = "$url" }""")

  /** The bundled application.conf resolved against `overrides` in place of the process environment. */
  private def bundled(overrides: String): ConfigSource =
    ConfigSource.fromConfig(
      ConfigFactory.parseString(overrides).withFallback(ConfigFactory.parseResources("application.conf")).resolve()
    )

  private def loaded(source: ConfigSource): Configuration =
    Configuration.load(source = source).fold(error => fail(s"configuration rejected: $error"), identity)

  test("bundled HOCON loads loopback defaults without a password"):
    // Shield substitutions from ambient HTTP_HOST/HTTP_PORT/OBS_WS_URL/OBS_WS_PASSWORD so the
    // bundled defaults are asserted deterministically in any environment.
    val config = Configuration.read(source =
      bundled(overrides =
        """HTTP_HOST="127.0.0.1", HTTP_PORT=8080, OBS_WS_URL="ws://localhost:4455", OBS_WS_PASSWORD=null"""
      )
    )
    assertEquals(
      (config.http, config.obs.clientConfig.passwordProvider.password()),
      (HttpConfig(host = "127.0.0.1", port = 8080), Right(None)),
    )

  test("missing required configuration is rejected"):
    assertEquals(Configuration.load(source = ConfigSource.string("")), Left(ConfigurationError.MissingOrMalformed))

  test("malformed HOCON is rejected without exposing source text"):
    assertEquals(
      Configuration.load(source = ConfigSource.string("secret {")),
      Left(ConfigurationError.MissingOrMalformed),
    )

  test("wrong field type is rejected"):
    assertEquals(
      Configuration.load(source = source(port = "not-a-number")),
      Left(ConfigurationError.MissingOrMalformed),
    )

  test("empty HTTP host is rejected"):
    assertEquals(Configuration.load(source = source(host = "")), Left(ConfigurationError.InvalidHttpHost))

  test("surrounding whitespace in the HTTP host is trimmed before validation and storage"):
    assertEquals(
      Configuration.load(source = source(host = " localhost ")).map(_.http),
      Right(HttpConfig(host = "localhost", port = 8080)),
    )

  test("whitespace-only HTTP host is rejected"):
    assertEquals(Configuration.load(source = source(host = "   ")), Left(ConfigurationError.InvalidHttpHost))

  test("port below range is rejected"):
    assertEquals(Configuration.load(source = source(port = "-1")), Left(ConfigurationError.InvalidHttpPort))

  test("port above range is rejected"):
    assertEquals(Configuration.load(source = source(port = "65536")), Left(ConfigurationError.InvalidHttpPort))

  test("validation reports host before port and port before OBS settings"):
    assertEquals(
      (
        Configuration.load(source = source(host = "", port = "65536", url = "http://x")),
        Configuration.load(source = source(port = "65536", url = "http://x")),
      ),
      (Left(ConfigurationError.InvalidHttpHost), Left(ConfigurationError.InvalidHttpPort)),
    )

  test("port range boundaries are accepted"):
    for port <- Seq("0", "65535") do
      assertEquals(Configuration.load(source = source(port = port)).map(_.http.port), Right(port.toInt), clue(port))

  test("invalid OBS settings are rejected"):
    assertEquals(
      Configuration.load(source = source(url = "http://localhost")),
      Left(ConfigurationError.InvalidObsSettings),
    )

  test("secret values remain available to the provider but are redacted in configuration rendering"):
    val config = loaded(source =
      ConfigSource.string(
        """http { host = "localhost", port = 8081 }, obs { url = "ws://localhost:4456", password = "top-secret" }"""
      )
    )
    assertEquals(config.obs.clientConfig.passwordProvider.password(), Right(Some("top-secret")))
    assertEquals(
      config.toString,
      "Configuration(HttpConfig(localhost,8081),ObsSettings(url=ws://localhost:4456, password=<set>))",
    )
    assert(!config.toString.contains("top-secret"))

  test("a blank OBS password is treated as no authentication"):
    val config = loaded(source =
      ConfigSource.string(
        """http { host = "127.0.0.1", port = 8080 }, obs { url = "ws://localhost:4455", password = "" }"""
      )
    )
    assertEquals(config.obs.clientConfig.passwordProvider.password(), Right(None))

  test("invalid startup configuration terminates with a redacted diagnostic"):
    val error = intercept[IllegalArgumentException]:
      Configuration.read(source = ConfigSource.string("secret {"))
    assertEquals(error.getMessage, "Invalid server configuration: MissingOrMalformed")

  test("bundled HOCON substitutions accept environment-style overrides"):
    val config = loaded(source =
      bundled(overrides =
        """HTTP_HOST="localhost", HTTP_PORT=8082, OBS_WS_URL="ws://localhost:4457", OBS_WS_PASSWORD="override-secret""""
      )
    )
    assertEquals(
      (config.http, config.obs.url, config.obs.password.map(_.value)),
      (HttpConfig(host = "localhost", port = 8082), "ws://localhost:4457", Some("override-secret")),
    )

  test("configuration rendering distinguishes an unset password without exposing wrapped secrets"):
    assertEquals(Sensitive(value = "do-not-print").toString, "***")
    assertEquals(
      ObsSettings(url = "ws://localhost:4455", password = None).toString,
      "ObsSettings(url=ws://localhost:4455, password=<unset>)",
    )

  test("configuration rendering strips URL userinfo, query and fragment"):
    val rendered = ObsSettings(url = "ws://user:secret@localhost:4455/path?token=t#f", password = None).toString
    assertEquals(rendered, "ObsSettings(url=ws://localhost:4455/path, password=<unset>)")

  test("configuration rendering reports an opaque URL as invalid instead of throwing"):
    assertEquals(
      ObsSettings(url = "ws:foo", password = None).toString,
      "ObsSettings(url=<invalid>, password=<unset>)",
    )

  test("configuration rendering reports a blank password as unset"):
    assertEquals(
      ObsSettings(url = "ws://localhost:4455", password = Some(Sensitive(value = "  "))).toString,
      "ObsSettings(url=ws://localhost:4455, password=<unset>)",
    )
