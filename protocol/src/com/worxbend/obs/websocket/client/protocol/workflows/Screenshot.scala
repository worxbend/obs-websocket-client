package com.worxbend.obs.websocket.client.protocol.workflows

import com.worxbend.obs.websocket.client.protocol.{Protocol, ProtocolError}
import com.worxbend.obs.websocket.client.protocol.requests.GetSourceScreenshotResponse
import java.util.Base64
import scala.util.control.Exception.catching

/** Decoded compressed image bytes; decoding does not parse an image or access the filesystem. */
final class Screenshot private (val mediaType: String, private val data: Array[Byte]):
  /** Immutable view of the decoded bytes. Boxed and cached on first access (several bytes of heap per image byte, kept
    * while this screenshot is reachable); prefer [[toByteArray]] for large images or I/O.
    */
  lazy val bytes: Vector[Byte] = data.toVector

  /** Defensive copy of the decoded bytes; mutating the result never affects this screenshot. */
  def toByteArray: Array[Byte] = data.clone()

  override def equals(other: Any): Boolean = other match
    case that: Screenshot => that.mediaType == mediaType && java.util.Arrays.equals(that.data, data)
    case _                => false

  override def hashCode: Int = 31 * mediaType.hashCode + java.util.Arrays.hashCode(data)

  /** Never prints the payload. */
  override def toString: String = s"Screenshot($mediaType, ${data.length} bytes)"

object Screenshot:
  private val DefaultMaxBytes: Int = Protocol.defaultMaxBytes

  /** Caps the `data:image/<type>;base64` prefix before the regex runs. */
  private val MaxHeaderLength: Int = 128

  /** Full-match `data:<image media type>;base64` header; the group captures the media type. */
  private val DataUriHeader: scala.util.matching.Regex = "data:(image/[A-Za-z0-9.+-]+);base64".r

  private val OverLimit: String     = "Image exceeds configured byte limit"
  private val NotDataUri: String    = "Expected base64 image data URI"
  private val InvalidBase64: String = "Invalid base64 image data"

  /** Longest padded base64 text that can decode to at most `maxBytes` bytes. */
  private def maxEncodedLength(maxBytes: Int): Long = ((maxBytes.toLong + 2) / 3) * 4

  /** Bounds allocations before decoding. Only base64 image data URIs are accepted. Left at path `maxBytes` for a
    * non-positive limit; otherwise at path `imageData` for a malformed header, invalid or empty base64, or data over
    * `maxBytes`.
    */
  def decode(dataUri: String, maxBytes: Int = DefaultMaxBytes): Either[ProtocolError, Screenshot] =
    if maxBytes <= 0 then Left(ProtocolError(path = "maxBytes", message = "Must be positive"))
    else
      val separator = dataUri.indexOf(',', 0, math.min(dataUri.length, MaxHeaderLength + 1))
      if separator < 0 then invalid(message = NotDataUri)
      else
        dataUri.take(separator) match
          case DataUriHeader(mediaType) =>
            val payloadLength = dataUri.length.toLong - separator - 1
            if payloadLength > maxEncodedLength(maxBytes = maxBytes) then invalid(message = OverLimit)
            else
              catching(classOf[IllegalArgumentException])
                .either(Base64.getDecoder.decode(dataUri.substring(separator + 1)))
                .left
                .flatMap(_ => invalid(message = InvalidBase64))
                .flatMap: decoded =>
                  if decoded.isEmpty then invalid(message = "Image data is empty")
                  else if decoded.length > maxBytes then invalid(message = OverLimit)
                  else Right(new Screenshot(mediaType = mediaType, data = decoded))
          case _ => invalid(message = NotDataUri)

  /** Decodes `response.imageData` with [[decode]]; same limits and Left cases. */
  def fromResponse(
    response: GetSourceScreenshotResponse,
    maxBytes: Int = DefaultMaxBytes,
  ): Either[ProtocolError, Screenshot] =
    decode(dataUri = response.imageData, maxBytes = maxBytes)

  private def invalid(message: String): Left[ProtocolError, Nothing] = Left(
    ProtocolError(path = "imageData", message = message)
  )
