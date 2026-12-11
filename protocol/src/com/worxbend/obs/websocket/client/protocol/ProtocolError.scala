package com.worxbend.obs.websocket.client.protocol

/** Safe protocol-level failure: either a structural decode failure or a local validation failure from a protocol-level
  * smart constructor (workflows, models). `path` names the JSON path or the invalid argument. Payload contents and
  * credentials are never included. For paths under a decoded frame, see the `$.d.` prefix rule on
  * [[Protocol.decode]].
  */
final case class ProtocolError(path: String, message: String)

object ProtocolError:
  /** Canonical byte-limit rejection. Callers classify oversize input by equality (path `$` with this message), not by
    * reference; decoders must not construct an equal value unless the input is oversized.
    */
  val SizeLimit: ProtocolError = ProtocolError(path = "$", message = "JSON exceeds configured byte limit")
