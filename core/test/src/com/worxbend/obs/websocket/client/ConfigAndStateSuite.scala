package com.worxbend.obs.websocket.client

import com.worxbend.obs.websocket.client.transport.TransportErrors
import munit.FunSuite
import scala.concurrent.duration.*

/** Unit tests for configuration, credentials, subscriptions, readiness policies, and connection states. */
class ConfigAndStateSuite extends FunSuite:
  private val httpEndpoint: String     = "http://localhost"
  private val config: ObsConfig        = ObsConfig()
  private val invalidAddress: ObsError =
    ObsError.InvalidConfiguration(message = "Expected ws/wss URI with host, without credentials, query or fragment")

  test("http URIs are rejected for the WebSocket client"):
    assertEquals(config.copy(uri = httpEndpoint).validate, Left(invalidAddress))

  test("URIs with embedded credentials are rejected"):
    assertEquals(config.copy(uri = "ws://a:b@localhost").validate, Left(invalidAddress))

  test("URIs with a query string are rejected so secrets cannot leak into requests or logs"):
    assertEquals(
      config.copy(uri = "ws://localhost/?token=secret").validate,
      Left(invalidAddress),
    )

  test("URIs with a fragment are rejected"):
    assertEquals(config.copy(uri = "ws://localhost/#token").validate, Left(invalidAddress))

  test("unparseable URIs are rejected"):
    assertEquals(config.copy(uri = "not a uri").validate, Left(TransportErrors.InvalidUri))

  test("plaintext credential exposure requires a password, the ws scheme and a remote host"):
    val password = Some("synthetic-test-password")
    assert(config.copy(uri = "ws://obs.internal.example:4455").plaintextCredentialsExposed(password = password))
    assert(!config.copy(uri = "ws://obs.internal.example:4455").plaintextCredentialsExposed(password = None))
    assert(!config.copy(uri = "wss://obs.internal.example:4455").plaintextCredentialsExposed(password = password))
    assert(!config.plaintextCredentialsExposed(password = password))
    assert(!config.copy(uri = "ws:opaque").plaintextCredentialsExposed(password = password))
    assert(!config.copy(uri = "not a uri").plaintextCredentialsExposed(password = password))

  test("loopback recognition covers localhost, 127.0.0.0/8 and ::1 without DNS resolution"):
    val loopback = Vector("localhost", "LOCALHOST", "127.0.0.1", "127.255.255.254", "::1", "[::1]")
    val remote   = Vector("example.com", "127.evil.example.com", "10.0.0.1", "127.0.0.256", "127..0.1", "127.0.0.1.")
    loopback.foreach(host => assert(ObsConfig.isLoopbackHost(host = host), s"$host must be loopback"))
    remote.foreach(host => assert(!ObsConfig.isLoopbackHost(host = host), s"$host must be remote"))

  test("every deadline must be positive"):
    val deadlines = Vector(
      config.copy(connectionTimeout = Duration.Zero),
      config.copy(handshakeTimeout  = Duration.Zero),
      config.copy(requestTimeout    = Duration.Zero),
      config.copy(shutdownTimeout   = Duration.Zero),
    )
    for invalid <- deadlines do
      assertEquals(invalid.validate, Left(ObsError.InvalidConfiguration(message = "All deadlines must be positive")))

  test("every buffer and message limit must be positive"):
    val limits = Vector(
      config.copy(maxInFlight          = 0),
      config.copy(outgoingCapacity     = 0),
      config.copy(subscriptionCapacity = 0),
      config.copy(maxMessageBytes      = 0),
    )
    for invalid <- limits do
      assertEquals(
        invalid.validate,
        Left(ObsError.InvalidConfiguration(message = "All buffer and message limits must be positive")),
      )

  test("the default test configuration is valid"):
    assert(config.validate.isRight)

  test("subscription masks validate bounds and expose presets"):
    assertEquals(
      EventSubscriptions.fromLong(value = -1),
      Left(ObsError.InvalidConfiguration(message = "Event subscription mask must be nonnegative")),
    )
    assertEquals(EventSubscriptions.fromLong(value = 0), Right(EventSubscriptions.none))
    assertEquals(
      EventSubscriptions.normal.value,
      com.worxbend.obs.websocket.client.protocol.enums.EventSubscription.All.value,
    )

  test("the connection state table permits and rejects explicit transitions"):
    assert(ConnectionState.transition(from = ConnectionState.Connecting, to = ConnectionState.AwaitingHello).isRight)
    assert(ConnectionState.transition(from = ConnectionState.Ready, to = ConnectionState.Closing).isRight)
    assert(ConnectionState.transition(from = ConnectionState.Closing, to = ConnectionState.Closed).isRight)
    assertEquals(
      ConnectionState.transition(from = ConnectionState.Closed, to = ConnectionState.Ready),
      Left(ObsError.InternalError(message = "Invalid state transition: Closed -> Ready")),
    )

  test("fixedNonBlank treats a blank or whitespace-only password as no password"):
    for value <- Vector(None, Some(""), Some(" \t\n")) do
      assertEquals(PasswordProvider.fixedNonBlank(value = value).password(), Right(None))
    assertEquals(PasswordProvider.fixedNonBlank(value = Some(" secret ")).password(), Right(Some(" secret ")))

  test("event subscription masks combine with a bitwise union"):
    val meters = EventSubscriptions.fromLong(value = 1L << 16).rightValue
    assertEquals((EventSubscriptions.normal | meters).value, EventSubscriptions.normal.value | (1L << 16))
    assertEquals(EventSubscriptions.none | EventSubscriptions.none, EventSubscriptions.none)

  test("explicit WebSocket ports must be within the TCP range"):
    for port <- Vector(0, 65536) do
      assertEquals(
        config.copy(uri = s"ws://localhost:$port").validate,
        Left(ObsError.InvalidConfiguration(message = "Explicit WebSocket port must be between 1 and 65535")),
      )
    for uri <- Vector("ws://localhost", "ws://localhost:1", "ws://localhost:65535") do
      assert(config.copy(uri = uri).validate.isRight)

  test("configuration rendering redacts invalid userinfo and query credentials"):
    for uri <- Vector("ws://user:secret@localhost", "ws://localhost?token=secret") do
      assert(!config.copy(uri = uri).toString.contains("secret"))
    assert(config.copy(uri = "not a uri").toString.contains("<invalid>"))

  test("configuration rendering reports an opaque URI as invalid instead of throwing"):
    assert(ObsConfig(uri = "ws:foo").toString.contains("<invalid>"))

  test("readiness delay rejects negative values"):
    assertEquals(
      ReadinessPolicy(maxAttempts = 2, delay = (-1).millis).validate,
      Left(ObsError.InvalidConfiguration(message = "Readiness attempts must be positive and delay nonnegative")),
    )
