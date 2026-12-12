package com.worxbend.obs.websocket.client

import java.net.{URI, URISyntaxException}
import scala.concurrent.duration.*
import com.worxbend.obs.websocket.client.protocol.Protocol
import com.worxbend.obs.websocket.client.protocol.enums.EventSubscription
import com.worxbend.obs.websocket.client.transport.TransportErrors
import ox.either.catching

/** Supplies credentials at connection time. Rendering never evaluates or exposes the secret. */
trait PasswordProvider:
  /** Resolve the password once per connection attempt; `None` attempts an unauthenticated session. Report expected
    * lookup failures as `Left` (e.g. `ObsError.InvalidConfiguration` or `ObsError.Authentication`); a thrown exception
    * is a defect and propagates raw from `ObsClient.withTransport` after the transport is closed.
    */
  def password(): Either[ObsError, Option[String]]
  final override def toString: String = "PasswordProvider(<redacted>)"

object PasswordProvider:
  /** No password; connect unauthenticated. */
  val none: PasswordProvider = fixed(value = None)

  /** Always resolves to the same value. */
  def fixed(value: Option[String]): PasswordProvider = new PasswordProvider:
    def password(): Either[ObsError, Option[String]] = Right(value)

  /** As [[fixed]], but a blank or whitespace-only value means no password. */
  def fixedNonBlank(value: Option[String]): PasswordProvider = fixed(value = value.filter(_.trim.nonEmpty))

/** Nonnegative event-category bitmask sent in Identify and [[ObsSession.reidentify]]. Build one from
  * [[EventSubscriptions.none]], [[EventSubscriptions.normal]] or [[EventSubscriptions.fromLong]] over the category bits
  * exposed as `EventSubscription.*.value`, and combine masks with `|`. High-volume meter categories are not part of
  * `normal`; subscribe to them explicitly.
  */
final case class EventSubscriptions private (value: Long):
  /** Union of both masks. OR of two nonnegative masks is nonnegative, so no validation is needed. */
  def |(other: EventSubscriptions): EventSubscriptions = new EventSubscriptions(value = value | other.value)

object EventSubscriptions:
  /** Subscribes to no events. */
  val none: EventSubscriptions = new EventSubscriptions(value = 0L)

  /** Every generated normal-volume category bit; tracks schema upgrades automatically. */
  val normal: EventSubscriptions = new EventSubscriptions(value = EventSubscription.All.value)

  /** Accepts any nonnegative mask, including bits this catalog does not know; returns
    * `Left(ObsError.InvalidConfiguration)` for a negative value.
    */
  def fromLong(value: Long): Either[ObsError, EventSubscriptions] =
    if value >= 0 then Right(new EventSubscriptions(value = value))
    else Left(ObsError.InvalidConfiguration(message = "Event subscription mask must be nonnegative"))

/** Connection and session tuning for a single OBS connection. The client connects, identifies (authenticating when a
  * password is supplied), discovers the server's capabilities, and serves the session for exactly one callback's
  * lifetime; there is no pooling and no automatic reconnect. [[validate]] runs before any connection attempt.
  */
final case class ObsConfig(
  /** WebSocket endpoint: `ws`/`wss` only, with a host and no userinfo, query or fragment. */
  uri: String = "ws://localhost:4455",
  /** Credentials resolved at connection time; see [[PasswordProvider]]. */
  passwordProvider: PasswordProvider = PasswordProvider.none,
  /** Bounds the TCP/WebSocket upgrade. */
  connectionTimeout: FiniteDuration = 10.seconds,
  /** Bounds the Hello/Identify handshake after the socket is open. */
  handshakeTimeout: FiniteDuration = 10.seconds,
  /** Default per-request budget when `RequestOptions` does not override it. */
  requestTimeout: FiniteDuration = 10.seconds,
  /** Bounds the graceful WebSocket Close handshake on shutdown before the connection is force-aborted. */
  shutdownTimeout: FiniteDuration = 3.seconds,
  /** Maximum requests sent but not yet answered; excess submissions fail with `ObsError.Overflow`. */
  maxInFlight: Int = 256,
  /** Wire messages queued for the writer; unlike [[maxInFlight]] this bounds backlog, not concurrency. */
  outgoingCapacity: Int = 256,
  /** Per-subscription event queue bound; a full queue triggers the subscription's `OverflowPolicy`. */
  subscriptionCapacity: Int = 128,
  /** Frame byte limit enforced on both directions: the transport rejects oversized outgoing sends with
    * [[ObsError.MessageTooLarge]], and oversized inbound frames fail the session and abort the connection
    * immediately, so a violating peer cannot keep it open.
    */
  maxMessageBytes: Int = Protocol.defaultMaxBytes,
  /** Initial event category mask sent in Identify. */
  eventSubscriptions: EventSubscriptions = EventSubscriptions.normal,
  /** Opt-in bounded retry of server NotReady (207) rejections during capability discovery at connect time. */
  readiness: Option[ReadinessPolicy] = None,
):
  /** Rejects non-`ws`/`wss` schemes, missing hosts, userinfo/query/fragment components, explicit ports outside
    * 1-65535, non-positive deadlines and limits, and an invalid [[ReadinessPolicy]]. On success returns this config.
    */
  def validate: Either[ObsError, ObsConfig] =
    for
      parsed <- parsedUri
      _      <- validateUri(parsed = parsed)
      _      <- validateLimits
      _      <- readiness.fold[Either[ObsError, Unit]](Right(()))(_.validate)
    yield this

  private def parsedUri: Either[ObsError, URI] =
    URI.create(uri).catching[IllegalArgumentException].left.map(_ => TransportErrors.InvalidUri)

  /** Shape first, then the explicit port. */
  private def validateUri(parsed: URI): Either[ObsError, Unit] =
    if !hasWebSocketAddress(parsed = parsed) || hasPrivateComponents(parsed = parsed) then
      Left(
        ObsError.InvalidConfiguration(message = "Expected ws/wss URI with host, without credentials, query or fragment")
      )
    else if parsed.getPort != -1 && (parsed.getPort < ObsConfig.MinPort || parsed.getPort > ObsConfig.MaxPort) then
      Left(
        ObsError.InvalidConfiguration(message =
          s"Explicit WebSocket port must be between ${ObsConfig.MinPort} and ${ObsConfig.MaxPort}"
        )
      )
    else Right(())

  /** Deadlines first, then buffer and message limits. */
  private def validateLimits: Either[ObsError, Unit] =
    if List(connectionTimeout, handshakeTimeout, requestTimeout, shutdownTimeout).exists(_ <= Duration.Zero) then
      Left(ObsError.InvalidConfiguration(message = "All deadlines must be positive"))
    else if List(maxInFlight, outgoingCapacity, subscriptionCapacity, maxMessageBytes).exists(_ <= 0) then
      Left(ObsError.InvalidConfiguration(message = "All buffer and message limits must be positive"))
    else Right(())

  private def hasWebSocketAddress(parsed: URI): Boolean =
    ObsConfig.WebSocketSchemes.contains(parsed.getScheme) && Option(parsed.getHost).nonEmpty

  /** True when a resolved password would authenticate over plaintext `ws` to a non-loopback host: the OBS
    * authentication hash then crosses the network in a form an eavesdropper can replay against that session.
    * Sessions resolve only validated configurations, so unparseable or hostless URIs are treated as unexposed here;
    * validation rejects them before any session starts.
    */
  private[client] def plaintextCredentialsExposed(password: Option[String]): Boolean =
    password.nonEmpty &&
      parsedUri.toOption.exists: parsed =>
        parsed.getScheme == ObsConfig.PlaintextScheme &&
          Option(parsed.getHost).exists(host => !ObsConfig.isLoopbackHost(host = host))

  private def hasPrivateComponents(parsed: URI): Boolean =
    Option(parsed.getUserInfo).nonEmpty || Option(parsed.getQuery).nonEmpty || Option(parsed.getFragment).nonEmpty

  /** Userinfo, query and fragment are rejected by validation and stripped here defensively; the path is rendered
    * verbatim, so put secrets in the PasswordProvider or validated handshake headers, never in the URI path. Passwords
    * never render.
    */
  override def toString: String =
    s"ObsConfig(uri=${ObsConfig.redactedUri(uri = uri)}, passwordProvider=<redacted>, maxInFlight=$maxInFlight, outgoingCapacity=$outgoingCapacity)"

object ObsConfig:
  private val MinPort: Int                  = 1
  private val MaxPort: Int                  = 65535
  private val PlaintextScheme: String       = "ws"
  private val WebSocketSchemes: Set[String] = Set(PlaintextScheme, "wss")

  /** Render a URI without userinfo, query or fragment; unparseable or opaque URIs (such as `ws:foo`) render as
    * `<invalid>` instead of throwing.
    */
  private[client] def redactedUri(uri: String): String =
    try
      val parsed = URI.create(uri)
      new URI(parsed.getScheme, null, parsed.getHost, parsed.getPort, parsed.getPath, null, null).toString
    catch case _: IllegalArgumentException | _: URISyntaxException => "<invalid>"

  /** Loopback spellings recognized without DNS resolution: `localhost`, the 127.0.0.0/8 IPv4 range, and `::1` (URI
    * hosts retain their brackets). Every other host is treated as remote.
    */
  private[client] def isLoopbackHost(host: String): Boolean =
    val bare = host.stripPrefix("[").stripSuffix("]")
    bare.equalsIgnoreCase("localhost") || bare == "::1" || isIpv4Loopback(host = bare)

  private def isIpv4Loopback(host: String): Boolean =
    val octets = host.split("\\.", -1)
    octets.length == 4 && octets.head == "127" && octets.forall(isOctet)

  private def isOctet(octet: String): Boolean =
    octet.matches("[0-9]{1,3}") && octet.toInt <= 255
