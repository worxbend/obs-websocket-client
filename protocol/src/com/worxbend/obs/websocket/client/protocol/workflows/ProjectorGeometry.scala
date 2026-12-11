package com.worxbend.obs.websocket.client.protocol.workflows

import com.worxbend.obs.websocket.client.protocol.ProtocolError
import java.nio.ByteBuffer
import java.util.Base64

/** Validated Qt saveGeometry 3.0 payload for a normal, undecorated projector window. `base64` is the standard base64
  * encoding of the 66-byte geometry blob that OBS projector requests accept.
  */
final class ProjectorGeometry private (val base64: String):
  override def equals(other: Any): Boolean = other match
    case that: ProjectorGeometry => base64 == that.base64
    case _                       => false

  override def hashCode: Int = base64.hashCode

  override def toString: String = s"ProjectorGeometry($base64)"

object ProjectorGeometry:
  // Qt saveGeometry 3.0 layout (big-endian): magic and version header, then the frame, normal and (after the screen
  // block) restored rectangles. The screen block is screen index, maximized and full-screen flags, and screen width.
  private val QtGeometryMagic: Int  = 0x01d9d0cb
  private val FormatMajor: Short    = 3
  private val FormatMinor: Short    = 0
  private val HeaderBytes: Int      = 8
  private val RectBytes: Int        = 16
  private val ScreenBlockBytes: Int = 10
  private val PayloadBytes: Int     = HeaderBytes + 3 * RectBytes + ScreenBlockBytes

  /** Coordinates are logical desktop pixels; screenWidth is the selected screen's logical width. Left at path
    * `geometry` for non-positive dimensions or a rectangle past signed 32-bit coordinates, and at path `screen` for a
    * negative screen index or non-positive screen width.
    */
  def window(
    x:           Int,
    y:           Int,
    width:       Int,
    height:      Int,
    screen:      Int,
    screenWidth: Int,
  ): Either[ProtocolError, ProjectorGeometry] =
    val right  = x.toLong + width - 1
    val bottom = y.toLong + height - 1
    if width <= 0 || height <= 0 then Left(ProtocolError(path = "geometry", message = "Dimensions must be positive"))
    else if screen < 0 || screenWidth <= 0 then
      Left(ProtocolError(path = "screen", message = "Screen index must be nonnegative and width positive"))
    else if right > Int.MaxValue || bottom > Int.MaxValue then
      Left(ProtocolError(path = "geometry", message = "Rectangle exceeds signed 32-bit coordinates"))
    else
      val rightEdge          = right.toInt
      val bottomEdge         = bottom.toInt
      val data               = ByteBuffer.allocate(PayloadBytes)
      def rect(): ByteBuffer = putRect(buffer = data, x = x, y = y, right = rightEdge, bottom = bottomEdge)
      val _                  = data.putInt(QtGeometryMagic).putShort(FormatMajor).putShort(FormatMinor)
      val _                  = rect() // frame rectangle
      val _                  = rect() // normal rectangle
      val _                  = data.putInt(screen).put(0.toByte).put(0.toByte).putInt(screenWidth)
      val _                  = rect() // restored rectangle
      Right(new ProjectorGeometry(base64 = Base64.getEncoder.encodeToString(data.array())))

  /** QDataStream serializes QRect using inclusive right/bottom coordinates. */
  private def putRect(buffer: ByteBuffer, x: Int, y: Int, right: Int, bottom: Int): ByteBuffer =
    buffer.putInt(x).putInt(y).putInt(right).putInt(bottom)
