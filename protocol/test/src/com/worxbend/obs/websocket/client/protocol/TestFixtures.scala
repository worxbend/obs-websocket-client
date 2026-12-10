package com.worxbend.obs.websocket.client.protocol

import java.nio.charset.StandardCharsets.UTF_8

/** Loads the JSON fixtures shared by the protocol test suites. */
private[protocol] object TestFixtures:
  /** Parses the classpath resource `name`, failing with the resource name and the parse error. */
  def json(name: String): JsonValue =
    val stream = getClass.getResourceAsStream(name)
    require(stream != null, s"Missing test resource $name")
    try
      JsonValue.parse(text = String(stream.readAllBytes(), UTF_8)) match
        case Right(value) => value
        case Left(error)  => throw new IllegalStateException(s"Cannot parse test resource $name: $error")
    finally stream.close()

  /** Parses `name` as a top-level JSON object. */
  def obj(name: String): JsonObject = json(name = name) match
    case value: JsonObject => value
    case _                 => throw new IllegalStateException(s"Test resource $name is not a JSON object")

  /** Parses `name` as a top-level JSON array of objects. */
  def objects(name: String): Vector[JsonObject] = json(name = name) match
    case JsonValue.Arr(values) =>
      values.map:
        case value: JsonObject => value
        case _                 => throw new IllegalStateException(s"Test resource $name holds a non-object element")
    case _ => throw new IllegalStateException(s"Test resource $name is not a JSON array")
