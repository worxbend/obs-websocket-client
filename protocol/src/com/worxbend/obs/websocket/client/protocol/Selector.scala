package com.worxbend.obs.websocket.client.protocol

/** Shared validation for name and UUID selectors such as [[SceneRef]] and [[InputRef]]. */
private[protocol] object Selector:
  /** Returns `value` unchanged, or a `ProtocolError` at `path` when it is empty or holds only chars <= U+0020
    * (`String.trim` semantics); other Unicode whitespace counts as content.
    */
  def nonBlank(value: String, path: String, message: String): Either[ProtocolError, String] =
    if value.trim.isEmpty then Left(ProtocolError(path = path, message = message)) else Right(value)
