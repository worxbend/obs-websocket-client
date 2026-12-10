package com.worxbend.obs.websocket.client.reconnect

import com.worxbend.obs.websocket.client.{ObsConfig, ObsError, ObsSession}

/** An attempt owns its complete session scope and returns only after that scope closes. */
trait ReconnectConnector:
  /** Opens one session, runs `use` inside its scope, and returns after the scope closes. A `Left` is classified by
    * the same [[ReconnectPolicy]] retry rules as a `Retry` cause and counts against the retry budget.
    */
  def connect[A](config: ObsConfig)(use: ObsSession => A): Either[ObsError, A]
