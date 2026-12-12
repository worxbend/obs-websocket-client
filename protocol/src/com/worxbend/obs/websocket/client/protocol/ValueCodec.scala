package com.worxbend.obs.websocket.client.protocol

import scala.annotation.tailrec
import scala.collection.mutable.Builder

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

  /** Package-private fast path for built-in scalar and nested-array codecs: appends directly to `out` and formats
    * `parentPath[index]` only when decoding fails.
    */
  sealed private[protocol] trait FastCodec[A] extends ValueCodec[A]:
    def decodeInto(
      value: JsonValue,
      out: Builder[A, Vector[A]],
      parentPath: String,
      index: Int,
    ): ProtocolError | Null

  abstract private class ScalarCodec[A](message: String) extends FastCodec[A]:
    final protected def mismatch(path: String): ProtocolError =
      ProtocolError(path = path, message = message)
    final protected def mismatchAt(parentPath: String, index: Int): ProtocolError =
      ProtocolError(path = elementPath(parentPath = parentPath, index = index), message = message)

  private def elementPath(parentPath: String, index: Int): String = s"$parentPath[$index]"

  /** Accepts `JsonValue.Str` only. */
  val string: ValueCodec[String] = new ScalarCodec[String](message = "Expected string"):
    def decode(value: JsonValue, path: String): Either[ProtocolError, String] = value match
      case JsonValue.Str(v) => Right(v)
      case _                => Left(mismatch(path = path))
    def decodeInto(
      value:      JsonValue,
      out:        Builder[String, Vector[String]],
      parentPath: String,
      index:      Int,
    ): ProtocolError | Null = value match
      case JsonValue.Str(v) =>
        val _ = out += v
        null
      case _ => mismatchAt(parentPath = parentPath, index = index)
    def encode(value: String): JsonValue = JsonValue.Str(value = value)

  /** Accepts `JsonValue.Num` only. */
  val number: ValueCodec[BigDecimal] = new ScalarCodec[BigDecimal](message = "Expected number"):
    def decode(value: JsonValue, path: String): Either[ProtocolError, BigDecimal] = value match
      case JsonValue.Num(v) => Right(v)
      case _                => Left(mismatch(path = path))
    def decodeInto(
      value:      JsonValue,
      out:        Builder[BigDecimal, Vector[BigDecimal]],
      parentPath: String,
      index:      Int,
    ): ProtocolError | Null = value match
      case JsonValue.Num(v) =>
        val _ = out += v
        null
      case _ => mismatchAt(parentPath = parentPath, index = index)
    def encode(value: BigDecimal): JsonValue = JsonValue.Num(value = value)

  /** Accepts `JsonValue.Bool` only. */
  val boolean: ValueCodec[Boolean] = new ScalarCodec[Boolean](message = "Expected boolean"):
    def decode(value: JsonValue, path: String): Either[ProtocolError, Boolean] = value match
      case JsonValue.Bool(v) => Right(v)
      case _                 => Left(mismatch(path = path))
    def decodeInto(
      value:      JsonValue,
      out:        Builder[Boolean, Vector[Boolean]],
      parentPath: String,
      index:      Int,
    ): ProtocolError | Null = value match
      case JsonValue.Bool(v) =>
        val _ = out += v
        null
      case _ => mismatchAt(parentPath = parentPath, index = index)
    def encode(value: Boolean): JsonValue = JsonValue.Bool(value = value)

  /** Decoded objects carry their dotted path so nested failures report full paths, consistent with `path[i]`. */
  val obj: ValueCodec[JsonObject] = new ValueCodec[JsonObject]:
    def decode(value: JsonValue, path: String): Either[ProtocolError, JsonObject] = value match
      case obj: JsonObject => Right(obj.at(path = path))
      case _               => Left(ProtocolError(path = path, message = "Expected object"))
    def encode(value: JsonObject): JsonValue = value

  /** Accepts any value, including `null`. */
  val json: ValueCodec[JsonValue] = new FastCodec[JsonValue]:
    def decode(value: JsonValue, path: String): Either[ProtocolError, JsonValue] = Right(value)
    def decodeInto(
      value:      JsonValue,
      out:        Builder[JsonValue, Vector[JsonValue]],
      parentPath: String,
      index:      Int,
    ): ProtocolError | Null =
      val _ = out += value
      null
    def encode(value: JsonValue): JsonValue = value

  /** Array with elements left undecoded; same error as `array(json)` without the per-element copy. */
  private[protocol] val jsonArray: ValueCodec[Vector[JsonValue]] = new ScalarCodec[Vector[JsonValue]](
    message = ExpectedArray
  ):
    def decode(value: JsonValue, path: String): Either[ProtocolError, Vector[JsonValue]] = value match
      case JsonValue.Arr(values) => Right(values)
      case _                     => Left(mismatch(path = path))
    def decodeInto(
      value:      JsonValue,
      out:        Builder[Vector[JsonValue], Vector[Vector[JsonValue]]],
      parentPath: String,
      index:      Int,
    ): ProtocolError | Null = value match
      case JsonValue.Arr(values) =>
        val _ = out += values
        null
      case _ => mismatchAt(parentPath = parentPath, index = index)
    def encode(value: Vector[JsonValue]): JsonValue = JsonValue.Arr(value = value)

  abstract private class ArrayCodecBase[A](element: ValueCodec[A]) extends ValueCodec[Vector[A]]:
    protected def decodeElements(values: Vector[JsonValue], path: String): Either[ProtocolError, Vector[A]]
    final def decode(value: JsonValue, path: String): Either[ProtocolError, Vector[A]] = value match
      case JsonValue.Arr(values) => decodeElements(values = values, path = path)
      case _                     => Left(ProtocolError(path = path, message = ExpectedArray))
    final def encode(value: Vector[A]): JsonValue = JsonValue.Arr(value = value.map(element.encode))

  final private class FastArrayCodec[A](element: FastCodec[A])
      extends ArrayCodecBase[A](element = element)
      with FastCodec[Vector[A]]:
    protected def decodeElements(values: Vector[JsonValue], path: String): Either[ProtocolError, Vector[A]] =
      val decoded = Vector.newBuilder[A]
      decodeValues(values = values, prefix = path, out = decoded) match
        case null                 => Right(decoded.result())
        case error: ProtocolError => Left(error)

    def decodeInto(
      value:      JsonValue,
      out:        Builder[Vector[A], Vector[Vector[A]]],
      parentPath: String,
      index:      Int,
    ): ProtocolError | Null = value match
      case JsonValue.Arr(values) =>
        val decoded = Vector.newBuilder[A]
        decodeValues(values = values, prefix = "", out = decoded) match
          case null =>
            val _ = out += decoded.result()
            null
          case error: ProtocolError =>
            ProtocolError(path = s"$parentPath[$index]${error.path}", message = error.message)
      case _ => ProtocolError(path = elementPath(parentPath = parentPath, index = index), message = ExpectedArray)

    private def decodeValues(
      values: Vector[JsonValue],
      prefix: String,
      out:    Builder[A, Vector[A]],
    ): ProtocolError | Null =
      // Hot path (meters, scene lists): one builder, stop at first error. No per-element Either or path String.
      out.sizeHint(values.length)
      @tailrec def loop(index: Int): ProtocolError | Null =
        if index == values.length then null
        else
          element.decodeInto(value = values(index), out = out, parentPath = prefix, index = index) match
            case null                 => loop(index = index + 1)
            case error: ProtocolError => error
      loop(index = 0)

  final private class StandardArrayCodec[A](element: ValueCodec[A]) extends ArrayCodecBase[A](element = element):
    protected def decodeElements(values: Vector[JsonValue], path: String): Either[ProtocolError, Vector[A]] =
      val decoded = Vector.newBuilder[A]
      decoded.sizeHint(values.length)
      @tailrec def loop(index: Int): Either[ProtocolError, Vector[A]] =
        if index == values.length then Right(decoded.result())
        else
          element.decode(value = values(index), path = elementPath(parentPath = path, index = index)) match
            case Right(entry) =>
              val _ = decoded += entry
              loop(index = index + 1)
            case Left(error) => Left(error)
      loop(index = 0)

  /** Decodes a JSON array element-wise, stopping at the first failure; element paths are `path[i]`. */
  def array[A](element: ValueCodec[A]): ValueCodec[Vector[A]] = element match
    case fast: FastCodec[A @unchecked] => new FastArrayCodec[A](element = fast)
    case _                             => new StandardArrayCodec[A](element = element)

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
