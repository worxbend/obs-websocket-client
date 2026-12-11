package com.worxbend.obs.websocket.client.protocol

/** One obs-websocket frame: the `op` code and its `d` payload object. */
final case class WireMessage(op: Int, data: JsonObject)
