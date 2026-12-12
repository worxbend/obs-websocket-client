package com.worxbend.obs.websocket.client.transport

import com.worxbend.obs.websocket.client.ObsError
import com.worxbend.obs.websocket.client.util.Utf8

/** Aggregates bounded JSON text fragments delivered by a WebSocket backend. UTF-8 size accounting is arithmetic per
  * fragment, so no encoded array is materialized per fragment. Any transport whose backend delivers decoded text
  * fragments — sync or streaming — can use it. Create one instance per incoming message; an instance is not reset
  * after it completes a message and must not be reused. Control frames and binary frames are the transport's own
  * concern.
  */
final private[client] class MessageAssembler(maxMessageBytes: Int):
  // Allocated on the first fragment of a multi-fragment message; the lone-final-fragment shortcut never needs it.
  private var text: java.lang.StringBuilder = null
  private var bytes                         = 0L

  /** Feeds one decoded text fragment. `Right(None)` means more fragments are expected; `Right(Some(message))`
    * completes the aggregation. A fragment that pushes the running total past the byte limit fails the message.
    */
  def appendFragment(payload: String, finalFragment: Boolean): Either[ObsError, Option[String]] =
    val total = bytes + Utf8.encodedLength(text = payload)
    if total > maxMessageBytes then
      Left(ObsError.MessageTooLarge(message = "Incoming message exceeds configured byte limit"))
    // Lone final fragment: hand payload back as-is. Skips builder copy-in plus toString copy-out.
    else if bytes == 0 && finalFragment then Right(Some(payload))
    else
      bytes = total
      val aggregated = builder(firstFragment = payload).append(payload)
      if finalFragment then Right(Some(aggregated.toString)) else Right(None)

  private val MinBuilderCapacity: Int = 16

  /** The aggregation buffer, sized from the first fragment on first use. */
  private def builder(firstFragment: String): java.lang.StringBuilder =
    if text eq null then text = new java.lang.StringBuilder(math.max(firstFragment.length * 2, MinBuilderCapacity))
    text
