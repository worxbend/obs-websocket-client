package com.worxbend.obs.websocket.client.protocol

import scala.annotation.tailrec

/** Structural codecs shared by generated bindings; unknown object keys are retained. */
trait ValueCodec[A]:
  /** Decodes `value` found at `path`. Must not throw: failures are `Left(ProtocolError(path, ...))` with `path`
    * unchanged and a message that never includes the value.
    */
  def decode(value: JsonValue, path: String): Either[ProtocolError, A]

  /** Encodes `value`; must be total. */
  def encode(value: A): JsonValue

object ValueCodec:
  private val ExpectedArray: String = "Expected array"

  /** Accepts `JsonValue.Str` only. */
  val string: ValueCodec[String] = simple[String](expected = "string")(write = JsonValue.Str.apply):
    case JsonValue.Str(v) => v

  /** Accepts `JsonValue.Num` only. */
  val number: ValueCodec[BigDecimal] = simple[BigDecimal](expected = "number")(write = JsonValue.Num.apply):
    case JsonValue.Num(v) => v

  /** Accepts `JsonValue.Bool` only. */
  val boolean: ValueCodec[Boolean] = simple[Boolean](expected = "boolean")(write = JsonValue.Bool.apply):
    case JsonValue.Bool(v) => v

  /** Decoded objects carry their dotted path so nested failures report full paths, consistent with `path[i]`. */
  val obj: ValueCodec[JsonObject] = new ValueCodec[JsonObject]:
    def decode(value: JsonValue, path: String): Either[ProtocolError, JsonObject] = value match
      case obj: JsonObject => Right(obj.at(path = path))
      case _               => Left(ProtocolError(path = path, message = "Expected object"))
    def encode(value: JsonObject): JsonValue = value

  /** Accepts any value, including `null`. */
  val json: ValueCodec[JsonValue] = new ValueCodec[JsonValue]:
    def decode(value: JsonValue, path: String): Either[ProtocolError, JsonValue] = Right(value)
    def encode(value: JsonValue): JsonValue                                      = value

  /** Array with elements left undecoded; same error as `array(json)` without the per-element copy. */
  private[protocol] val jsonArray: ValueCodec[Vector[JsonValue]] = new ValueCodec[Vector[JsonValue]]:
    def decode(value: JsonValue, path: String): Either[ProtocolError, Vector[JsonValue]] = value match
      case JsonValue.Arr(values) => Right(values)
      case _                     => Left(ProtocolError(path = path, message = ExpectedArray))
    def encode(value: Vector[JsonValue]): JsonValue = JsonValue.Arr(value = value)

  private def simple[A](expected: String)(write: A => JsonValue)(read: PartialFunction[JsonValue, A]): ValueCodec[A] =
    new ValueCodec[A]:
      private val lifted: JsonValue => Option[A]                           = read.lift
      def decode(value: JsonValue, path: String): Either[ProtocolError, A] =
        lifted(value).toRight(ProtocolError(path = path, message = s"Expected $expected"))
      def encode(value: A): JsonValue = write(value)

  /** Decodes a JSON array element-wise, stopping at the first failure; element paths are `path[i]`. */
  def array[A](element: ValueCodec[A]): ValueCodec[Vector[A]] = new ValueCodec[Vector[A]]:
    def decode(value: JsonValue, path: String): Either[ProtocolError, Vector[A]] = value match
      case JsonValue.Arr(values) =>
        // Hot path (meters, scene lists): one builder, stop at first error. No zipWithIndex tuples, no accumulator
        // Either per element.
        val decoded = Vector.newBuilder[A]
        decoded.sizeHint(values.length)
        @tailrec def loop(index: Int): Either[ProtocolError, Vector[A]] =
          if index == values.length then Right(decoded.result())
          else
            element.decode(value = values(index), path = s"$path[$index]") match
              case Right(entry) =>
                val _ = decoded += entry
                loop(index = index + 1)
              case Left(error) => Left(error)
        loop(index = 0)
      case _ => Left(ProtocolError(path = path, message = ExpectedArray))
    def encode(value: Vector[A]): JsonValue = JsonValue.Arr(value = value.map(element.encode))

  /** Maps JSON `null` to `None` in both directions; other values go through `element`. */
  def nullable[A](element: ValueCodec[A]): ValueCodec[Option[A]] = new ValueCodec[Option[A]]:
    def decode(value: JsonValue, path: String): Either[ProtocolError, Option[A]] = value match
      case JsonValue.Null => Right(None)
      case other          => element.decode(value = other, path = path).map(Some(_))
    def encode(value: Option[A]): JsonValue = value.fold[JsonValue](JsonValue.Null)(element.encode)

  /** Encodes one request field: `Missing` omits `name`, `Null` writes JSON `null`, `Value` writes the encoded value. */
  def put[A](name: String, field: Field[A], codec: ValueCodec[A]): Map[String, JsonValue] = field match
    case Field.Missing      => Map.empty
    case Field.Null         => Map(name -> JsonValue.Null)
    case Field.Value(value) => Map(name -> codec.encode(value = value))
