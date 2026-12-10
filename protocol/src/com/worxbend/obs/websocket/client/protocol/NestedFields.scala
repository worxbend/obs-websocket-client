package com.worxbend.obs.websocket.client.protocol

/** Schema dotted paths describe nested JSON, not literal wire keys. Explicit child fields override parent keys. */
private[protocol] object NestedFields:
  def encode(fields: Map[String, JsonValue]): JsonObject =
    val parents = fields.filterNot(_._1.contains('.'))
    JsonObject(
      fields = fields.toVector
        .filter(_._1.contains('.'))
        .sortBy(_._1)
        .foldLeft(parents):
          case (current, (path, value)) => put(fields = current, path = path.split("\\.").toList, value = value)
    )

  private def put(fields: Map[String, JsonValue], path: List[String], value: JsonValue): Map[String, JsonValue] =
    path match
      case Nil            => fields
      case key :: Nil     => fields.updated(key, value)
      case parent :: rest =>
        fields.get(parent) match
          case None =>
            fields.updated(parent, JsonObject(fields = put(fields = Map.empty, path = rest, value = value)))
          case Some(obj: JsonObject) =>
            fields.updated(parent, JsonObject(fields = put(fields = obj.fields, path = rest, value = value)))
          // Preserve an invalid explicit parent so request validation rejects it instead of silently repairing it.
          case Some(_) => fields

  def field[A](
    data:     JsonObject,
    name:     String,
    codec:    ValueCodec[A],
    nullable: Boolean,
  ): Either[ProtocolError, Field[A]] =
    splitFirst(name = name) match
      case None => data.field(name = name, codec = codec, nullable = nullable)
      case Some((parent, _)) if !data.fields.contains(parent) => Right(Field.Missing)
      case Some((parent, child))                              =>
        data
          .required(name = parent, codec = ValueCodec.obj)
          .flatMap(nested => field(data = nested, name = child, codec = codec, nullable = nullable))

  def required[A](data: JsonObject, name: String, codec: ValueCodec[A]): Either[ProtocolError, A] =
    splitFirst(name = name) match
      case None                  => data.required(name = name, codec = codec)
      case Some((parent, child)) =>
        data
          .required(name = parent, codec = ValueCodec.obj)
          .flatMap(nested => required(data = nested, name = child, codec = codec))

  /** Splits a dotted name at its first dot into parent key and remaining path. */
  private def splitFirst(name: String): Option[(String, String)] =
    val separator = name.indexOf('.')
    Option.when(separator >= 0)((name.take(separator), name.drop(separator + 1)))
