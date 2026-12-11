package com.worxbend.obs.websocket.client.protocol.models

import com.worxbend.obs.websocket.client.protocol.*

/** Validated view of an OBS Canvas object. `raw` retains every field, including unknown additions. */
final class Canvas private (
  val raw:          JsonObject,
  val canvasName:   String,
  val canvasUuid:   String,
  val canvasWidth:  Field[BigDecimal],
  val canvasHeight: Field[BigDecimal],
) extends ObjectModel:
  override def equals(other: Any): Boolean = ObjectModel.sameRaw(self = this, other = other)
  override def hashCode: Int               = raw.hashCode
  override def toString: String            = s"Canvas($raw)"

object Canvas:
  /** Codec over a JSON object; a non-object value or a failing field yields Left at the caller's path. Encoding
    * returns `raw` unchanged.
    */
  val codec: ValueCodec[Canvas] = ObjectModel.codec(read = decode)

  /** Validates the known fields of `data` and keeps the whole object as `raw`. Left names the first missing or
    * mistyped field.
    */
  def decode(data: JsonObject): Either[ProtocolError, Canvas] =
    for
      canvasName   <- data.required(name = "canvasName", codec = ValueCodec.string)
      canvasUuid   <- data.required(name = "canvasUuid", codec = ValueCodec.string)
      canvasWidth  <- data.field(name = "canvasWidth", codec = ValueCodec.number, nullable = true)
      canvasHeight <- data.field(name = "canvasHeight", codec = ValueCodec.number, nullable = true)
    yield new Canvas(
      raw          = data,
      canvasName   = canvasName,
      canvasUuid   = canvasUuid,
      canvasWidth  = canvasWidth,
      canvasHeight = canvasHeight,
    )
