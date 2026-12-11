package com.worxbend.obs.websocket.client.protocol.models

import com.worxbend.obs.websocket.client.protocol.*

/** Validated view of an OBS Output object. `raw` retains every field, including unknown additions. */
final class Output private (
  val raw:          JsonObject,
  val outputName:   String,
  val outputKind:   String,
  val outputWidth:  BigDecimal,
  val outputHeight: BigDecimal,
  val outputActive: Boolean,
  val outputFlags:  OutputFlags,
) extends ObjectModel:
  override def equals(other: Any): Boolean = ObjectModel.sameRaw(self = this, other = other)
  override def hashCode: Int               = raw.hashCode
  override def toString: String            = s"Output($raw)"

object Output:
  /** Codec over a JSON object; a non-object value or a failing field yields Left at the caller's path. Encoding
    * returns `raw` unchanged.
    */
  val codec: ValueCodec[Output] = ObjectModel.codec(read = decode)

  /** Validates the known fields of `data` and keeps the whole object as `raw`. Left names the first missing or
    * mistyped field.
    */
  def decode(data: JsonObject): Either[ProtocolError, Output] =
    for
      outputName   <- data.required(name = "outputName", codec = ValueCodec.string)
      outputKind   <- data.required(name = "outputKind", codec = ValueCodec.string)
      outputWidth  <- data.required(name = "outputWidth", codec = ValueCodec.number)
      outputHeight <- data.required(name = "outputHeight", codec = ValueCodec.number)
      outputActive <- data.required(name = "outputActive", codec = ValueCodec.boolean)
      outputFlags  <- data.required(name = "outputFlags", codec = OutputFlags.codec)
    yield new Output(
      raw          = data,
      outputName   = outputName,
      outputKind   = outputKind,
      outputWidth  = outputWidth,
      outputHeight = outputHeight,
      outputActive = outputActive,
      outputFlags  = outputFlags,
    )
