package com.worxbend.obs.websocket.client.transport

import com.worxbend.obs.websocket.client.ObsError

/** Transport error values shared by core and the adapters, so every backend reports the same text. Tests pin each
  * message, so keep the strings byte-identical.
  */
private[client] object TransportErrors:
  /** The server answered the upgrade request without switching protocols. Tests pin the text. */
  val UpgradeRejected: ObsError = ObsError.Transport(message = "WebSocket upgrade rejected")

  /** The connection could not be established at all. Tests pin the text. */
  val ConnectionFailed: ObsError = ObsError.Transport(message = "WebSocket connection failed")

  /** A socket read or write failed after the connection opened. Tests pin the text. */
  val IoFailed: ObsError = ObsError.Transport(message = "WebSocket I/O failed")

  /** A WebSocket operation failed for a reason other than I/O or a close. Tests pin the text. */
  val OperationFailed: ObsError = ObsError.Transport(message = "WebSocket operation failed")

  /** The connection closed, with the peer's close code when it sent one. Tests pin the text. */
  def closed(closeCode: Option[Int]): ObsError = ObsError.Transport(message = "WebSocket closed", closeCode = closeCode)

  /** Connection acquisition exceeded `connectionTimeout`. Tests pin the text. */
  val ConnectionTimedOut: ObsError = ObsError.Timeout(operation = "connection")

  /** The configured URI does not parse. Tests pin the text. */
  val InvalidUri: ObsError = ObsError.InvalidConfiguration(message = "Invalid WebSocket URI")
