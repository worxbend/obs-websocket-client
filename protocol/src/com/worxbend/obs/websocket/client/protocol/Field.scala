package com.worxbend.obs.websocket.client.protocol

/** Distinguishes omission, explicit JSON null and a supplied value. */
enum Field[+A]:
  case Missing
  case Null
  case Value(value: A)

object Field:
  /** A plain value means a supplied field: `sceneName = "Studio"` reads as `Field.Value("Studio")`.
    *
    * Applying this conversion at a call site needs `import scala.language.implicitConversions` (or
    * `-language:implicitConversions`); without it the compiler emits a feature warning. `Field.Value(x)` is the
    * warning-free spelling.
    */
  given [A]: Conversion[A, Field[A]] = Value(_)
