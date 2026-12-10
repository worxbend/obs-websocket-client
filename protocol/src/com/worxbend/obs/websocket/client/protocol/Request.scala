package com.worxbend.obs.websocket.client.protocol

/** A request whose response decodes to `A`. Implementing this trait is a supported extension point for request types
  * the generated catalog does not cover.
  */
trait Request[A]:
  /** Wire `d.requestType` value. */
  def requestType: String

  /** Wire `d.requestData` object. */
  def requestData: JsonObject

  /** Decodes the wire `d.responseData` object (empty when absent). Must not throw; reports failures as `Left`. */
  def decodeResponse(data: JsonObject): Either[ProtocolError, A]

  /** Checks `requestData` against the catalog decoder for a known catalog request type. Unknown request types pass
    * through unchanged as `Right(())`.
    */
  final def validate: Either[ProtocolError, Unit] =
    Catalog.decodeRequest(name = requestType, data = requestData).map(_ => ())

/** Explicit escape hatch for extensions and requests added by newer peers. Bypasses the session capability check in
  * `request` and `batch`; the catalog decoder also falls back to this representation for unknown request types.
  */
final case class RawRequest(requestType: String, requestData: JsonObject = JsonObject.empty)
    extends Request[JsonObject]:
  def decodeResponse(data: JsonObject): Either[ProtocolError, JsonObject] = Right(data)
