package com.worxbend.obs.websocket.client

import com.worxbend.obs.websocket.client.protocol.Event

/** Latest value per key in a sampling interval. Eviction drops the least recently updated key. */
final case class EventWindow[K](values: Vector[(K, Event)] = Vector.empty, coalesced: Long = 0L, evicted: Long = 0L):
  private[client] def add(key: K, event: Event, maxKeys: Int): EventWindow[K] =
    val index = values.indexWhere(_._1 == key)
    if index >= 0 then
      copy(values = values.patch(from = index, other = Nil, replaced = 1) :+ (key -> event), coalesced = coalesced + 1)
    else if values.size == maxKeys then copy(values = values.tail :+ (key -> event), evicted = evicted + 1)
    else copy(values                                = values :+ (key -> event))
