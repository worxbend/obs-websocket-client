package com.worxbend.obs.websocket.client.protocol

final case class WireMessage(op: Int, data: JsonObject)
