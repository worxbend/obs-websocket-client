package com.worxbend.obs.websocket.client.protocol.models

import com.worxbend.obs.websocket.client.protocol.*

/** Validated view of an OBS Filter object. `raw` retains every field, including unknown additions. */
final class Filter private (
  val raw:            JsonObject,
  val filterName:     String,
  val filterKind:     String,
  val filterIndex:    BigDecimal,
  val filterEnabled:  Boolean,
  val filterSettings: Field[JsonObject],
) extends ObjectModel:
  override def equals(other: Any): Boolean = ObjectModel.sameRaw(self = this, other = other)
  override def hashCode: Int               = raw.hashCode
  override def toString: String            = s"Filter($raw)"

object Filter:
  /** Codec over a JSON object; a non-object value or a failing field yields Left at the caller's path. Encoding
    * returns `raw` unchanged.
    */
  val codec: ValueCodec[Filter] = ObjectModel.codec(read = decode)

  /** Validates the known fields of `data` and keeps the whole object as `raw`. Left names the first missing or
    * mistyped field.
    */
  def decode(data: JsonObject): Either[ProtocolError, Filter] =
    for
      filterName     <- data.required(name = "filterName", codec = ValueCodec.string)
      filterKind     <- data.required(name = "filterKind", codec = ValueCodec.string)
      filterIndex    <- data.required(name = "filterIndex", codec = ValueCodec.number)
      filterEnabled  <- data.required(name = "filterEnabled", codec = ValueCodec.boolean)
      filterSettings <- data.field(name = "filterSettings", codec = ValueCodec.obj, nullable = true)
    yield new Filter(
      raw            = data,
      filterName     = filterName,
      filterKind     = filterKind,
      filterIndex    = filterIndex,
      filterEnabled  = filterEnabled,
      filterSettings = filterSettings,
    )
