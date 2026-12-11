package com.worxbend.obs.websocket.client.protocol.models

import com.worxbend.obs.websocket.client.protocol.*

/** Validated view of an OBS Transition object. `raw` retains every field, including unknown additions. */
final class Transition private (
  val raw:                    JsonObject,
  val transitionName:         String,
  val transitionKind:         String,
  val transitionConfigurable: Boolean,
  val transitionFixed:        Boolean,
  val transitionUuid:         Field[String],
) extends ObjectModel:
  override def equals(other: Any): Boolean = ObjectModel.sameRaw(self = this, other = other)
  override def hashCode: Int               = raw.hashCode
  override def toString: String            = s"Transition($raw)"

object Transition:
  /** Codec over a JSON object; a non-object value or a failing field yields Left at the caller's path. Encoding
    * returns `raw` unchanged.
    */
  val codec: ValueCodec[Transition] = ObjectModel.codec(read = decode)

  /** Validates the known fields of `data` and keeps the whole object as `raw`. Left names the first missing or
    * mistyped field.
    */
  def decode(data: JsonObject): Either[ProtocolError, Transition] =
    for
      transitionName         <- data.required(name = "transitionName", codec = ValueCodec.string)
      transitionKind         <- data.required(name = "transitionKind", codec = ValueCodec.string)
      transitionConfigurable <- data.required(name = "transitionConfigurable", codec = ValueCodec.boolean)
      transitionFixed        <- data.required(name = "transitionFixed", codec = ValueCodec.boolean)
      transitionUuid         <- data.field(name = "transitionUuid", codec = ValueCodec.string, nullable = true)
    yield new Transition(
      raw                    = data,
      transitionName         = transitionName,
      transitionKind         = transitionKind,
      transitionConfigurable = transitionConfigurable,
      transitionFixed        = transitionFixed,
      transitionUuid         = transitionUuid,
    )
