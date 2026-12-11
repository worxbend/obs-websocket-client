package com.worxbend.obs.websocket.client.transport

import com.worxbend.obs.websocket.client.ObsError
import java.util.Locale
import java.util.regex.Pattern

/** Additional upgrade headers. Values are never included in diagnostics or rendering. Two instances are equal when
  * they hold the same entries in the same order.
  */
final class HandshakeHeaders private (private[client] val entries: Vector[(String, String)]):
  override def equals(that: Any): Boolean = that match
    case other: HandshakeHeaders => entries == other.entries
    case _                       => false

  override def hashCode: Int = entries.hashCode

  override def toString: String = "HandshakeHeaders(<redacted>)"

object HandshakeHeaders:
  private val ReservedNames: Set[String] =
    Set("connection", "upgrade", "host", "content-length", "transfer-encoding", "expect")

  private val TokenPattern: Pattern = Pattern.compile("[!#$%&'*+.^_`|~0-9A-Za-z-]+")

  /** No additional upgrade headers. */
  val empty: HandshakeHeaders = new HandshakeHeaders(entries = Vector.empty)

  /** Rejects invalid HTTP characters and headers owned by the WebSocket handshake. */
  def create(entries: Vector[(String, String)]): Either[ObsError, HandshakeHeaders] =
    if entries.forall(isAllowed) then Right(new HandshakeHeaders(entries = entries))
    else Left(ObsError.InvalidConfiguration(message = "Invalid or reserved WebSocket handshake header"))

  private def isAllowed(name: String, value: String): Boolean =
    val lower = name.toLowerCase(Locale.ROOT)
    TokenPattern.matcher(name).matches() &&
    !ReservedNames.contains(lower) && !lower.startsWith("sec-websocket-") &&
    value.forall(c => c == '\t' || (c >= ' ' && c <= '~'))
