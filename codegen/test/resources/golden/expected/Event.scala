// Generated from the pinned OBS schema (sha256: fbbeded637bee2326c3f29f045480d8622adab5c4872d13c056f73513fdde881). Do not edit.
package com.worxbend.obs.websocket.client.protocol

/** Typed OBS event with its decoded payload.
  *
  * Sessions deliver decoded catalog events and [[UnknownEvent]] for types this catalog does not know.
  */
trait Event:
  /** Wire `d.eventType`. */
  def eventType: String

  /** Event payload. For [[UnknownEvent]] this is the wire `d.eventData`. For catalog events it is re-encoded from the
    * typed fields on each call, so unknown wire fields are not included. Subscribe to raw events
    * (`ObsSession.withRawEvents`) to get the wire object.
    */
  def eventData: JsonObject

/** Raw representation for events unknown to the pinned catalog. */
final case class UnknownEvent(eventType: String, eventData: JsonObject) extends Event

/** Event envelope dispatch by `eventType`; unknown events decode to [[UnknownEvent]]. */
object Event:
  /** Known types use their typed decoder; Left names the failing field. Unknown types yield Right([[UnknownEvent]]). */
  def decode(eventType: String, data: JsonObject): Either[ProtocolError, Event] = eventType match
    case "Changed" => events.Changed.decode(data)
    case _ => Right(UnknownEvent(eventType, data))
