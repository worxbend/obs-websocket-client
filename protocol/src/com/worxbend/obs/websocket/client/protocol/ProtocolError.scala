package com.worxbend.obs.websocket.client.protocol

/** Safe protocol-level failure: either a structural decode failure or a local validation failure from a protocol-level
  * smart constructor (workflows, models). `path` names the JSON path or the invalid argument. Payload contents and
  * credentials are never included.
  */
final case class ProtocolError(path: String, message: String)

object ProtocolError:
  /** Distinct instance for byte-limit rejections, so callers can classify oversize separately from malformed input. */
  val SizeLimit: ProtocolError = ProtocolError(path = "$", message = "JSON exceeds configured byte limit")
