package com.worxbend.obs.websocket.client.protocol

import com.github.plokhotnyuk.jsoniter_scala.core.JsonWriterException

object Protocol:
  /** Default frame byte limit; ObsConfig.maxMessageBytes starts from this value. Sized for base64 screenshot payloads,
    * which routinely exceed 1 MiB.
    */
  val defaultMaxBytes: Int = 16 * 1024 * 1024

  private val OpKey: String   = "op"
  private val DataKey: String = "d"

  /** Parses one obs-websocket frame into its `op` code and `d` payload.
    *
    * Returns `ProtocolError.SizeLimit` when `text` exceeds `maxBytes` UTF-8 bytes or `maxBytes < 1`. Other failures
    * carry a structural path: `$` for malformed JSON or a non-object root, `$.op` for a missing or non-Int32 `op`,
    * and `$.d` for a missing or non-object `d`. Messages never echo the input.
    *
    * Accessor errors on the returned `data` object are reported under the `$.d.` prefix. Objects pulled out of it by a
    * raw `fields` lookup report paths relative to themselves.
    */
  def decode(text: String, maxBytes: Int = defaultMaxBytes): Either[ProtocolError, WireMessage] =
    for
      json     <- JsonValue.parse(text = text, maxBytes = maxBytes)
      envelope <- ValueCodec.obj.decode(value = json, path = "$")
      op       <- envelope.int(name = OpKey)
      data     <- envelope.obj(name = DataKey)
    yield WireMessage(op = op, data = data)

  /** Renders `message` as an obs-websocket JSON frame.
    *
    * Throws `com.github.plokhotnyuk.jsoniter_scala.core.JsonWriterException` when a string value or key contains an
    * unpaired UTF-16 surrogate, or when nesting is deeper than 1024; callers should treat this as an invalid request,
    * not a transport defect.
    */
  def encode(message: WireMessage): String = JsonValue.render(
    value = JsonObject(
      fields = Map(
        OpKey   -> JsonValue.Num(value = BigDecimal(message.op)),
        DataKey -> message.data,
      )
    )
  )

  /** Internal: [[encode]] with an unpaired UTF-16 surrogate or nesting deeper than 1024 reported as an invalid
    * request, not a transport defect. Any other writer failure gets a fixed, payload-free reason.
    */
  private[client] def encodeChecked(message: WireMessage): Either[ProtocolError, String] =
    try Right(encode(message = message))
    catch case error: JsonWriterException => Left(JsonValue.encodeFailure(error = error))
