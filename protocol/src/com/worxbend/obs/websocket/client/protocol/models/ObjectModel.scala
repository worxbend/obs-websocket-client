package com.worxbend.obs.websocket.client.protocol.models

import com.worxbend.obs.websocket.client.protocol.*

/** Read-only, validated projection; serialization always preserves the complete original object.
  *
  * The `models` package is hand-maintained, not generated: the pinned OBS schema does not describe nested object
  * shapes. A new view must be registered in [[TypedPayloads]] and in `protocol/test/resources/model-fixtures.json`;
  * `ObjectModelSuite` is the drift and compatibility check.
  *
  * Not an extension point: implementations outside this package are unsupported and may break when views are added.
  *
  * @note
  *   Equality is the concrete class plus `raw`.
  */
trait ObjectModel:
  def raw: JsonObject
  final def toJson: JsonObject = raw

private[models] object ObjectModel:
  def codec[A <: ObjectModel](read: JsonObject => Either[ProtocolError, A]): ValueCodec[A] = new ValueCodec[A]:
    def decode(value: JsonValue, path: String): Either[ProtocolError, A] =
      ValueCodec.obj.decode(value = value, path = path).flatMap(read)
    def encode(value: A): JsonValue = value.raw

  /** Value equality for views: same concrete class and equal `raw`. The typed fields derive from `raw`. */
  def sameRaw(self: ObjectModel, other: Any): Boolean = other match
    case model: ObjectModel => model.getClass == self.getClass && model.raw == self.raw
    case _                  => false
