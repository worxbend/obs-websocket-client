package com.worxbend.obs.websocket.client.reconnect

import com.worxbend.obs.websocket.client.{ObsConfig, ObsError, ObsSession}

/** An attempt owns its complete session scope and returns only after that scope closes. Implementations must let any
  * exception thrown by `use` propagate unchanged after closing the scope; [[Reconnect]] relies on this for its
  * `onNotice` and `use` defect contract.
  */
trait ReconnectConnector:
  /** Opens one session, runs `use` inside its scope, and returns after the scope closes. A `Left` is classified by
    * the same [[ReconnectPolicy]] retry rules as a `Retry` cause and counts against the retry budget. Any exception
    * thrown by `use` must propagate unchanged after the scope closes.
    */
  def connect[A](config: ObsConfig)(use: ObsSession => A): Either[ObsError, A]
