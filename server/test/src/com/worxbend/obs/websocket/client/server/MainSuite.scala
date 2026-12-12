package com.worxbend.obs.websocket.client.server

import java.nio.file.Files
import ox.ExitCode

class MainSuite extends munit.FunSuite:
  private val loopbackSwaggerUrl: String = "http://127.0.0.1:8080/docs"

  test("swagger URL substitutes loopback for the IPv4 wildcard bind"):
    assertEquals(Main.swaggerUrl(host = "0.0.0.0", port = 8080), loopbackSwaggerUrl)

  test("swagger URL substitutes loopback for the IPv6 wildcard bind"):
    assertEquals(Main.swaggerUrl(host = "::", port = 8080), loopbackSwaggerUrl)
    assertEquals(Main.swaggerUrl(host = "[::]", port = 8080), loopbackSwaggerUrl)

  test("swagger URL brackets an IPv6 host"):
    assertEquals(Main.swaggerUrl(host = "::1", port = 8080), "http://[::1]:8080/docs")

  test("swagger URL keeps a routable host unchanged"):
    // TEST-NET-1 literal: never the loopback substitute and resolves without DNS.
    assertEquals(Main.swaggerUrl(host = "192.0.2.10", port = 8080), "http://192.0.2.10:8080/docs")

  test("swagger URL keeps an unresolvable host instead of failing"):
    assertEquals(Main.swaggerUrl(host = "no-such-host.invalid", port = 8080), "http://no-such-host.invalid:8080/docs")

  test("no arguments select the default configuration source"):
    assertEquals(
      Configuration.load(source = Main.configSource(args = Seq.empty)),
      Configuration.load(source = pureconfig.ConfigSource.default),
    )

  test("invalid configuration file exits with status 1 and logs only the error case"):
    val source = Files.createTempFile("obs-server-invalid", ".conf")
    try
      val _                = Files.writeString(source, "secret-token {")
      val (exit, messages) = LogCapture.withCapturedLogs(loggerClass = Main.getClass):
        ox.supervised(Main.run(args = Vector(source.toString)))
      assertEquals(
        (exit, messages),
        (ExitCode.Failure(exitCode = 1), Vector("Invalid server configuration: MissingOrMalformed")),
      )
      assert(!messages.exists(_.contains("secret-token")), messages)
    finally Files.delete(source)
