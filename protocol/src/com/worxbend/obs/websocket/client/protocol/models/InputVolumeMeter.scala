package com.worxbend.obs.websocket.client.protocol.models

import com.worxbend.obs.websocket.client.protocol.*

/** Validated view of an OBS InputVolumeMeter object. `raw` retains every field, including unknown additions. */
final class InputVolumeMeter private (
  val raw:            JsonObject,
  val inputName:      String,
  val inputLevelsMul: Vector[Vector[BigDecimal]],
  val inputUuid:      Field[String],
) extends ObjectModel:
  override def equals(other: Any): Boolean = ObjectModel.sameRaw(self = this, other = other)
  override def hashCode: Int               = raw.hashCode
  override def toString: String            = s"InputVolumeMeter($raw)"

object InputVolumeMeter:
  private val levelsCodec: ValueCodec[Vector[Vector[BigDecimal]]] =
    ValueCodec.array(element = ValueCodec.array(element = ValueCodec.number))

  /** Codec over a JSON object; a non-object value or a failing field yields Left at the caller's path. Encoding
    * returns `raw` unchanged.
    */
  val codec: ValueCodec[InputVolumeMeter] = ObjectModel.codec(read = decode)

  /** Validates the known fields of `data` and keeps the whole object as `raw`. Left names the first missing or
    * mistyped field.
    */
  def decode(data: JsonObject): Either[ProtocolError, InputVolumeMeter] =
    for
      inputName      <- data.required(name = "inputName", codec = ValueCodec.string)
      inputLevelsMul <- data.required(name = "inputLevelsMul", codec = levelsCodec)
      inputUuid      <- data.field(name = "inputUuid", codec = ValueCodec.string, nullable = true)
    yield new InputVolumeMeter(
      raw            = data,
      inputName      = inputName,
      inputLevelsMul = inputLevelsMul,
      inputUuid      = inputUuid,
    )
