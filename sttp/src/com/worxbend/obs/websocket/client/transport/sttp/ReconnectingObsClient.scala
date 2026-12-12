package com.worxbend.obs.websocket.client.transport.sttp

import com.worxbend.obs.websocket.client.reconnect.{
  ConnectionGeneration,
  Reconnect,
  ReconnectConnector,
  ReconnectDecision,
  ReconnectNotice,
  ReconnectPolicy,
  ReconnectTiming,
}
import com.worxbend.obs.websocket.client.transport.JdkClientOptions
import com.worxbend.obs.websocket.client.{ObsConfig, ObsError, ObsSession}

/** Opt-in reconnect over the sttp backend. Each successful attempt invokes a fresh, explicitly identified callback.
  * Requests from old generations are never retained or resubmitted. Applications must recreate their local event
  * subscriptions inside every generation callback. The retry budget and backoff restart only when a generation's
  * callback lasts at least `policy.resetAfter`; the backend-agnostic loop lives in
  * [[com.worxbend.obs.websocket.client.reconnect.Reconnect]].
  */
object ReconnectingObsClient:
  /** Owned-client settings (`clientOptions`, proxy/TLS) reused for every new connection generation. */
  def run[A](
    config:        ObsConfig,
    policy:        ReconnectPolicy,
    timing:        ReconnectTiming = ReconnectTiming.live,
    onNotice:      ReconnectNotice => Unit = _ => (),
    options:       SttpOptions = SttpOptions(),
    clientOptions: JdkClientOptions = JdkClientOptions(),
  )(use: (ConnectionGeneration, ObsSession) => ReconnectDecision[A]): Either[ObsError, A] =
    for
      validConfig  <- config.validate
      validOptions <- options.validate
      result       <-
        val connector = new ReconnectConnector:
          def connect[B](attemptConfig: ObsConfig)(consume: ObsSession => B): Either[ObsError, B] =
            SttpObsClient.connect(config = attemptConfig, options = validOptions, clientOptions = clientOptions)(use =
              consume
            )
        Reconnect.run(
          connector = connector,
          config    = validConfig,
          policy    = policy,
          timing    = timing,
          onNotice  = onNotice,
        )(
          use = use
        )
    yield result
