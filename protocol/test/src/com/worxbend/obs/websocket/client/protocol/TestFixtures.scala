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

  /** The generated catalog fixtures: one object per request, response and event. */
  lazy val catalog: Vector[JsonObject] = objects(name = "/catalog-fixtures.json")

  /** Returns the catalog fixtures of `kind` (`request`, `response` or `event`). */
  def catalogOf(kind: String): Vector[JsonObject] = catalog.filter(_.string(name = "kind").contains(kind))

  /** Returns the catalog fixture of `kind` named `name`, failing the test when it is absent. */
  def catalogFixture(kind: String, name: String)(using munit.Location): JsonObject =
    catalog
      .find(fixture => fixture.string(name = "kind").contains(kind) && fixture.string(name = "name").contains(name))
      .getOrElse(munit.Assertions.fail(message = s"Missing catalog fixture $kind $name"))

  /** Returns the field descriptors listed under a fixture's `fields` key. */
  def fieldDescriptors(fixture: JsonObject)(using munit.Location): Vector[JsonObject] =
    fixture.array(name = "fields").orFail.map:
      case descriptor: JsonObject => descriptor
      case other                  => munit.Assertions.fail(message = s"Field descriptor is not an object: $other")

  /** Returns the names of the fixture fields marked optional. */
  def optionalFieldNames(fixture: JsonObject)(using munit.Location): Set[String] =
    fieldDescriptors(fixture = fixture)
      .filter(_.boolean(name = "optional").orFail)
      .map(_.string(name = "name").orFail)
      .toSet

  extension [A](result: Either[ProtocolError, A])
    /** Returns the decoded value, or fails the test with the error path and message. */
    def orFail(using munit.Location): A =
      result.fold(error => munit.Assertions.fail(message = s"${error.path}: ${error.message}"), identity)

    /** Returns the error, or fails the test with the unexpected value. */
    def failure(using munit.Location): ProtocolError =
      result.fold(identity, value => munit.Assertions.fail(message = s"Expected a ProtocolError, got $value"))
