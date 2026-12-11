package com.worxbend.obs.websocket.client

import com.worxbend.obs.websocket.client.protocol.Event
import ox.discard
import scala.collection.mutable

/** Latest value per key in a sampling interval. Eviction drops the least recently updated key. The counters cover this
  * window only; `SampledSubscription.droppedWindows` counts whole windows lost.
  *
  * @param values
  *   the latest event per key, ordered from least to most recently updated
  * @param coalesced
  *   events in this window replaced by a newer event for the same key
  * @param evicted
  *   keys dropped from this window to stay within `maxKeys`, the least recently updated first
  */
final case class EventWindow[K](values: Vector[(K, Event)] = Vector.empty, coalesced: Long = 0L, evicted: Long = 0L)

/** Accumulates one sampling window in constant time per event. Confined to one sampler thread; create one per window.
  * Insertion order is update order, so the head is always the least recently updated key.
  */
final private[client] class WindowBuilder[K](maxKeys: Int):
  private val latest    = mutable.LinkedHashMap.empty[K, Event]
  private var coalesced = 0L
  private var evicted   = 0L

  /** Records `event` as the latest value for `key`, moving the key to the most recently updated position. */
  def add(key: K, event: Event): Unit =
    if latest.remove(key).isDefined then coalesced += 1
    else if latest.size == maxKeys then
      latest.remove(latest.head._1).discard
      evicted += 1
    latest.update(key, event)

  def result(): EventWindow[K] = EventWindow(values = latest.toVector, coalesced = coalesced, evicted = evicted)
