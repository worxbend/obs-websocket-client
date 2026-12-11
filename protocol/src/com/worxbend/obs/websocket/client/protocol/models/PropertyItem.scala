package com.worxbend.obs.websocket.client.protocol.models

import com.worxbend.obs.websocket.client.protocol.*

/** Validated view of an OBS PropertyItem object. `raw` retains every field, including unknown additions. */
final class PropertyItem private (
  val raw:         JsonObject,
  val itemName:    String,
  val itemEnabled: Boolean,
  val itemValue:   JsonValue,
) extends ObjectModel:
  override def equals(other: Any): Boolean = ObjectModel.sameRaw(self = this, other = other)
  override def hashCode: Int               = raw.hashCode
  override def toString: String            = s"PropertyItem($raw)"

object PropertyItem:
  /** Codec over a JSON object; a non-object value or a failing field yields Left at the caller's path. Encoding
    * returns `raw` unchanged.
    */
  val codec: ValueCodec[PropertyItem] = ObjectModel.codec(read = decode)

  /** Validates the known fields of `data` and keeps the whole object as `raw`. Left names the first missing or
    * mistyped field.
    */
  def decode(data: JsonObject): Either[ProtocolError, PropertyItem] =
    for
      itemName    <- data.required(name = "itemName", codec = ValueCodec.string)
      itemEnabled <- data.required(name = "itemEnabled", codec = ValueCodec.boolean)
      itemValue   <- data.required(name = "itemValue", codec = ValueCodec.json)
    yield new PropertyItem(raw = data, itemName = itemName, itemEnabled = itemEnabled, itemValue = itemValue)
