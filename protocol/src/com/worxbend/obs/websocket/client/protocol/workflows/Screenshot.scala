package com.worxbend.obs.websocket.client.protocol.workflows

import com.worxbend.obs.websocket.client.protocol.ProtocolError
import com.worxbend.obs.websocket.client.protocol.requests.GetSourceScreenshotResponse
import java.util.Base64
import scala.util.control.Exception.catching

/** Decoded compressed image bytes; decoding does not parse an image or access the filesystem. */
final class Screenshot private (val mediaType: String, val bytes: Vector[Byte])

object Screenshot:
  private val DefaultMaxBytes: Int = 16 * 1024 * 1024

  /** Full-match `data:<image media type>;base64` header; the group captures the media type. */
  private val DataUriHeader: scala.util.matching.Regex = "data:(image/[A-Za-z0-9.+-]+);base64".r

  /** Bounds allocations before decoding. Only base64 image data URIs are accepted. Left at path `maxBytes` for a
    * non-positive limit; otherwise at path `imageData` for a malformed header, invalid or empty base64, or data over
    * `maxBytes`.
    */
  def decode(dataUri: String, maxBytes: Int = DefaultMaxBytes): Either[ProtocolError, Screenshot] =
    val separator = dataUri.indexOf(',')
    if maxBytes <= 0 then Left(ProtocolError(path = "maxBytes", message = "Must be positive"))
    else if separator < 0 || separator > 128 then invalid(message = "Expected base64 image data URI")
    else
      dataUri.take(separator) match
        case DataUriHeader(mediaType) =>
          if dataUri.length.toLong - separator - 1 > ((maxBytes.toLong + 2) / 3) * 4 then
            invalid(message = "Image exceeds configured byte limit")
          else
            catching(classOf[IllegalArgumentException])
              .either(Base64.getDecoder.decode(dataUri.substring(separator + 1)))
              .left
              .map(_ => ProtocolError(path = "imageData", message = "Invalid base64 image data"))
              .flatMap: decoded =>
                if decoded.isEmpty then invalid(message = "Image data is empty")
                else if decoded.length > maxBytes then invalid(message = "Image exceeds configured byte limit")
                else Right(new Screenshot(mediaType = mediaType, bytes = decoded.toVector))
        case _ => invalid(message = "Expected base64 image data URI")

  /** Decodes `response.imageData` with [[decode]]; same limits and Left cases. */
  def fromResponse(
    response: GetSourceScreenshotResponse,
    maxBytes: Int = DefaultMaxBytes,
  ): Either[ProtocolError, Screenshot] =
    decode(dataUri = response.imageData, maxBytes = maxBytes)

  private def invalid(message: String): Left[ProtocolError, Nothing] = Left(
    ProtocolError(path = "imageData", message = message)
  )
