package com.worxbend.obs.websocket.client.protocol

/** Shared validation for name and UUID selectors such as [[SceneRef]] and [[InputRef]]. */
private[protocol] object Selector:
  private val BlankName: String = "Name must not be blank"
  private val BlankUuid: String = "UUID must not be blank"

  /** Returns `value` unchanged, or a `ProtocolError` at `path` when it is empty or holds only chars <= U+0020
    * (`String.trim` semantics); other Unicode whitespace counts as content.
    */
  def nonBlank(value: String, path: String, message: String): Either[ProtocolError, String] =
    if value.trim.isEmpty then Left(ProtocolError(path = path, message = message)) else Right(value)

  /** [[nonBlank]] with the shared blank-name message. */
  def name(value: String, path: String): Either[ProtocolError, String] =
    nonBlank(value = value, path = path, message = BlankName)

  /** [[nonBlank]] with the shared blank-UUID message. */
  def uuid(value: String, path: String): Either[ProtocolError, String] =
    nonBlank(value = value, path = path, message = BlankUuid)
