package com.worxbend.obs.websocket.client.protocol

import com.github.plokhotnyuk.jsoniter_scala.core.{
  readFromArray,
  writeToString,
  JsonReader,
  JsonReaderException,
  JsonValueCodec,
  JsonWriter,
  JsonWriterException,
  ReaderConfig,
}
import java.math.MathContext
import java.nio.charset.StandardCharsets.UTF_8
import scala.collection.mutable

/** Lossless JSON values. Numbers deliberately retain decimal precision. */
sealed trait JsonValue

object JsonValue:
  final case class Str(value: String)            extends JsonValue
  final case class Num(value: BigDecimal)        extends JsonValue
  final case class Bool(value: Boolean)          extends JsonValue
  final case class Arr(value: Vector[JsonValue]) extends JsonValue
  case object Null                               extends JsonValue

  /** Bounds the depth of any value read, with the root at depth 0, for objects and arrays alike. A value at depth 65
    * is rejected, so an empty container may sit at depth 64 (65 nested empty arrays parse). The reasons below are
    * whitelisted in [[structuralReasons]].
    */
  private val MaxDepth           = 64
  private val NestingReason      = s"JSON nesting exceeds $MaxDepth"
  private val DuplicateKeyReason = "duplicate JSON key"

  // Larger than MaxDepth so every value that encodes today keeps encoding; it only stops stack overflow.
  private val MaxEncodeDepth                = 1024
  private[protocol] val EncodeNestingReason = s"JSON nesting exceeds $MaxEncodeDepth"

  // jsoniter 2.41.x fixed message prefix for an unpaired UTF-16 surrogate in a string or key.
  private val SurrogateMessagePrefix = "illegal char sequence of surrogate pair"

  /** Exclusive jsoniter bounds for numbers (jsoniter's `bigDecimalScaleLimit` and `bigDecimalDigitsLimit` defaults):
    * the effective maximum is |scale| 6177 and 307 digits. They bound allocation and must stay in step with
    * [[structuralReasons]] and the ProtocolSuite boundary tests.
    */
  private val ScaleLimit: Int  = 6178
  private val DigitsLimit: Int = 308

  given codec: JsonValueCodec[JsonValue] with
    def nullValue: JsonValue                                       = Null
    def decodeValue(in: JsonReader, default: JsonValue): JsonValue = read(in = in, depth = 0)
    private def read(in: JsonReader, depth: Int): JsonValue        =
      if depth > MaxDepth then in.decodeError(NestingReason)
      in.nextToken() match
        case '{' => readObject(in = in, depth = depth)
        case '[' => readArray(in = in, depth = depth)
        case '"' =>
          in.rollbackToken()
          Str(value = in.readString(null))
        case 't' | 'f' =>
          in.rollbackToken()
          Bool(value = in.readBoolean())
        case 'n' => in.readNullOrError(Null, "expected JSON value")
        case _   =>
          in.rollbackToken()
          // UNLIMITED keeps every digit (no rounding); the limits reject oversized numbers.
          Num(value = in.readBigDecimal(null, MathContext.UNLIMITED, ScaleLimit, DigitsLimit))

    /** Reads fields after the opening token, rejecting duplicates before decoding their values. */
    private def readObject(in: JsonReader, depth: Int): JsonObject =
      val fields = Map.newBuilder[String, JsonValue]
      if !in.isNextToken('}') then
        in.rollbackToken()
        // Duplicate detection shares one mutable set: HashSet.add hashes once per key and
        // allocates nothing per key, unlike rebuilding an immutable Set per entry.
        val keys = mutable.HashSet.empty[String]
        var more = true
        while more do
          val key = in.readKeyAsString()
          if !keys.add(key) then in.decodeError(DuplicateKeyReason)
          val _ = fields += key -> read(in = in, depth = depth + 1)
          more = in.isNextToken(',')
        if !in.isCurrentToken('}') then in.decodeError("expected object end")
      JsonObject(fields = fields.result())

    /** Reads elements after the opening token using the same nesting budget as objects. */
    private def readArray(in: JsonReader, depth: Int): Arr =
      val values = Vector.newBuilder[JsonValue]
      if !in.isNextToken(']') then
        in.rollbackToken()
        var more = true
        while more do
          val _ = values += read(in = in, depth = depth + 1)
          more = in.isNextToken(',')
        if !in.isCurrentToken(']') then in.decodeError("expected array end")
      Arr(value = values.result())

    def encodeValue(value: JsonValue, out: JsonWriter): Unit = write(value = value, out = out, depth = 0)

    /** Writes `value` with the same depth convention as [[read]]: the root is depth 0. Children are written from
      * while loops, not `foreach` closures, so each nesting level costs one stack frame.
      */
    private def write(value: JsonValue, out: JsonWriter, depth: Int): Unit =
      if depth > MaxEncodeDepth then out.encodeError(EncodeNestingReason)
      value match
        case JsonObject(fields) =>
          out.writeObjectStart()
          // Per-object key sorting (O(k log k)) buys canonical, test-deterministic output; accepted at OBS message rates.
          val entries = if fields.size < 2 then fields.iterator else fields.toArray.sortInPlaceBy(_._1).iterator
          while entries.hasNext do
            val (key, entry) = entries.next()
            out.writeKey(key)
            write(value = entry, out = out, depth = depth + 1)
          out.writeObjectEnd()
        case Str(value)  => out.writeVal(value)
        case Num(value)  => out.writeVal(value)
        case Bool(value) => out.writeVal(value)
        case Arr(values) =>
          out.writeArrayStart()
          val elements = values.iterator
          while elements.hasNext do write(value = elements.next(), out = out, depth = depth + 1)
          out.writeArrayEnd()
        case Null => out.writeNull()

  /** Decoding errors contain structure only, never the potentially secret input. jsoniter appends a payload hex dump to
    * every message, so only whitelisted fixed reasons may surface; everything else stays "Malformed JSON". A string
    * that exceeds the char buffer is the frame size limit. Failures that are not parse errors propagate.
    */
  def parse(text: String, maxBytes: Int = Protocol.defaultMaxBytes): Either[ProtocolError, JsonValue] =
    // The UTF-8 byte count subsumes the char count: every char encodes to at least one byte.
    if maxBytes < 1 || text.length > maxBytes then Left(ProtocolError.SizeLimit)
    else
      val bytes = text.getBytes(UTF_8)
      if bytes.length > maxBytes then Left(ProtocolError.SizeLimit)
      else
        try Right(readFromArray[JsonValue](buf = bytes, config = readerConfig(maxBytes = maxBytes)))
        catch case error: JsonReaderException => Left(decodeFailure(error = error))

  /** jsoniter's `withMaxCharBufSize` rejects anything above this. */
  private val jsoniterMaxCharBufSize: Int = 2147483645

  /** The default 4 MiB char buffer is below the frame limit, so screenshot text would be rejected as malformed. */
  private def readerConfig(maxBytes: Int): ReaderConfig =
    if maxBytes <= ReaderConfig.maxCharBufSize then ReaderConfig
    else ReaderConfig.withMaxCharBufSize(math.min(maxBytes, jsoniterMaxCharBufSize))

  /** Fixed structural reasons from this codec and jsoniter's numeric limits; they describe shape, never content. */
  private val structuralReasons = List(
    NestingReason,
    DuplicateKeyReason,
    "value exceeds limit for number of digits",
    "value exceeds limit for scale",
  )

  /** jsoniter's fixed char-buffer failure. Its message includes a hex dump, so only the prefix is matched. */
  private val tooLongStringReason = "too long string exceeded 'maxCharBufSize'"

  // Package-visible for tests: a non-jsoniter throwable may carry a null message and must still
  // collapse to "Malformed JSON" instead of NPEing.
  private[protocol] def decodeFailure(error: Throwable): ProtocolError =
    val message                           = Option(error.getMessage)
    def reported(reason: String): Boolean = message.exists(_.startsWith(s"$reason, offset:"))
    if reported(reason      = tooLongStringReason) then ProtocolError.SizeLimit
    else ProtocolError(path = "$", message = structuralReasons.find(reported).getOrElse("Malformed JSON"))

  private val UnpairedSurrogateReason: String = "String contains an unpaired UTF-16 surrogate"
  private val UnencodableReason: String       = "JSON value cannot be encoded"

  /** Classifies a [[render]] failure at path `$`: nesting bound, unpaired surrogate, or a fixed payload-free reason. */
  private[protocol] def encodeFailure(error: JsonWriterException): ProtocolError =
    val reason =
      if isEncodeNesting(error = error) then EncodeNestingReason
      else if isUnpairedSurrogate(error = error) then UnpairedSurrogateReason
      else UnencodableReason
    ProtocolError(path = "$", message = reason)

  /** Renders `value` as compact JSON. Throws `com.github.plokhotnyuk.jsoniter_scala.core.JsonWriterException` when a
    * string value or key contains an unpaired UTF-16 surrogate, or when nesting is deeper than 1024 (root at depth 0);
    * callers should treat this as an invalid request, not a transport defect.
    */
  def render(value: JsonValue): String = writeToString(value)

  /** Whether a render failure is the encode nesting bound. Prefix match: jsoniter may append text to the message. */
  private[protocol] def isEncodeNesting(error: JsonWriterException): Boolean =
    Option(error.getMessage).exists(_.startsWith(EncodeNestingReason))

  /** Whether a render failure is an unpaired UTF-16 surrogate. Prefix match: jsoniter appends the offset. */
  private[protocol] def isUnpairedSurrogate(error: JsonWriterException): Boolean =
    Option(error.getMessage).exists(_.startsWith(SurrogateMessagePrefix))

/** The `parent` path tracks nesting for errors only and is excluded from equality. Single-list apply/copy remain
  * source-compatible.
  */
final case class JsonObject(fields: Map[String, JsonValue])(private val parent: String = "") extends JsonValue:
  def copy(fields:               Map[String, JsonValue]): JsonObject = new JsonObject(fields = fields)(parent = parent)
  def copy(): JsonObject                                             = new JsonObject(fields = fields)(parent = parent)
  private[protocol] def at(path: String): JsonObject                 = new JsonObject(fields = fields)(parent = path)
  private def child(name:        String): String                     = if parent.isEmpty then name else s"$parent.$name"

  // Accessor errors use the dotted (or `[i]`-indexed) path of this object, from the decoding codec, as a prefix.

  /** Reads a required string field; a missing field and `null` are both errors. */
  def string(name: String): Either[ProtocolError, String] = required(name = name, codec = ValueCodec.string)

  /** Reads a required number that is a whole value within `Int` range. */
  def int(name: String): Either[ProtocolError, Int] =
    required(name = name, codec = ValueCodec.number).flatMap: value =>
      Either.cond(
        value.isValidInt,
        value.toInt,
        ProtocolError(path = child(name = name), message = "Expected 32-bit integer"),
      )

  /** Reads a required object field; the result carries this field's path for nested errors. */
  def obj(name: String): Either[ProtocolError, JsonObject] = required(name = name, codec = ValueCodec.obj)

  /** Reads a required array field with elements left undecoded. */
  def array(name: String): Either[ProtocolError, Vector[JsonValue]] =
    required(name = name, codec = ValueCodec.jsonArray)

  /** Reads a required boolean field. */
  def boolean(name: String): Either[ProtocolError, Boolean] = required(name = name, codec = ValueCodec.boolean)

  /** Reads a string that may be absent (`None`); an explicit `null` is rejected. */
  def optionalString(name: String): Either[ProtocolError, Option[String]] =
    fields.get(name) match
      case None        => Right(None)
      case Some(value) => ValueCodec.string.decode(value = value, path = child(name = name)).map(Some(_))

  /** Reads a present field through `codec`; absence yields "Required field is missing". */
  def required[A](name: String, codec: ValueCodec[A]): Either[ProtocolError, A] =
    val path = child(name = name)
    fields
      .get(name)
      .toRight(ProtocolError(path = path, message = "Required field is missing"))
      .flatMap(codec.decode(_, path = path))

  /** Reads a three-state field: absent is `Field.Missing`, `null` is `Field.Null` only when `nullable`, otherwise the
    * value goes through `codec` (so `null` on a non-nullable field is a codec error).
    */
  def field[A](name: String, codec: ValueCodec[A], nullable: Boolean): Either[ProtocolError, Field[A]] =
    fields.get(name) match
      case None                             => Right(Field.Missing)
      case Some(JsonValue.Null) if nullable => Right(Field.Null)
      case Some(value) => codec.decode(value = value, path = child(name = name)).map(Field.Value(_))

object JsonObject:
  def apply(fields: Map[String, JsonValue]): JsonObject = new JsonObject(fields = fields)(parent = "")
  val empty: JsonObject                                 = JsonObject(fields = Map.empty)
