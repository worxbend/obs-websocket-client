package com.worxbend.obs.websocket.client.protocol.models

import com.worxbend.obs.websocket.client.protocol.*

/** Validated view of an OBS Scene object. `raw` retains every field, including unknown additions. */
final class Scene private (
  val raw:        JsonObject,
  val sceneName:  String,
  val sceneIndex: BigDecimal,
  val sceneUuid:  Field[String],
) extends ObjectModel:
  override def equals(other: Any): Boolean = ObjectModel.sameRaw(self = this, other = other)
  override def hashCode: Int               = raw.hashCode
  override def toString: String            = s"Scene($raw)"

object Scene:
  /** Codec over a JSON object; a non-object value or a failing field yields Left at the caller's path. Encoding
    * returns `raw` unchanged.
    */
  val codec: ValueCodec[Scene] = ObjectModel.codec(read = decode)

  /** Validates the known fields of `data` and keeps the whole object as `raw`. Left names the first missing or
    * mistyped field.
    */
  def decode(data: JsonObject): Either[ProtocolError, Scene] =
    for
      sceneName  <- data.required(name = "sceneName", codec = ValueCodec.string)
      sceneIndex <- data.required(name = "sceneIndex", codec = ValueCodec.number)
      sceneUuid  <- data.field(name = "sceneUuid", codec = ValueCodec.string, nullable = true)
    yield new Scene(raw = data, sceneName = sceneName, sceneIndex = sceneIndex, sceneUuid = sceneUuid)
