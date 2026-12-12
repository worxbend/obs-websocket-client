package com.worxbend.obs.websocket.client.protocol

/** Typed event selection. Generated event companions provide a selector that checks the actual decoded subtype.
  * `eventType` is the wire name; `select` narrows a decoded event to `E` or returns `None`.
  */
final class EventSelector[E <: Event] private (
  val eventType: String,
  val select:    Event => Option[E],
)

object EventSelector:
  /** Builds a selector for `eventType`; `select` returns `Some` only for events of subtype `E`. */
  def apply[E <: Event](eventType: String)(select: Event => Option[E]): EventSelector[E] =
    new EventSelector(eventType = eventType, select = select)
