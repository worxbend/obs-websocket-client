package com.worxbend.obs.websocket.client.transport.sttp

import _root_.sttp.client4.WebSocketSyncBackend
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
  /** Owned-client settings (`clientOptions`, proxy/TLS) reused for every new connection generation. `config` and
    * `options` are validated once before the first attempt; invalid input returns `InvalidConfiguration` without
    * connecting or notifying `onNotice`. Each attempt opens through [[SttpObsClient.connect]] and follows its error
    * contract.
    */
  def run[A](
    config:        ObsConfig,
    policy:        ReconnectPolicy,
    timing:        ReconnectTiming = ReconnectTiming.live,
    onNotice:      ReconnectNotice => Unit = _ => (),
    options:       SttpOptions = SttpOptions(),
    clientOptions: JdkClientOptions = JdkClientOptions(),
  )(use: (ConnectionGeneration, ObsSession) => ReconnectDecision[A]): Either[ObsError, A] =
    runValidated(
      config        = config,
      policy        = policy,
      timing        = timing,
      onNotice      = onNotice,
      options       = options,
      makeConnector = validOptions =>
        new ReconnectConnector:
          def connect[B](attemptConfig: ObsConfig)(consume: ObsSession => B): Either[ObsError, B] =
            SttpObsClient.connect(config = attemptConfig, options = validOptions, clientOptions = clientOptions)(use =
              consume
            ),
    )(use = use)

  /** Caller-owned `WebSocketSyncBackend` reused across connection generations, including on failure; the library
    * never closes `backend`. `abortConnection` must promptly and idempotently force-close the active connection without
    * closing a shared backend, and tolerate repeated invocations across attempts. `config` and `options` are validated
    * once before the first attempt; invalid input returns `InvalidConfiguration` without connecting or notifying
    * `onNotice`. Each attempt opens through [[SttpObsClient.withBackend]] and follows its error contract.
    */
  def withBackend[A](
    backend:         WebSocketSyncBackend,
    config:          ObsConfig,
    abortConnection: () => Unit,
    policy:          ReconnectPolicy,
    timing:          ReconnectTiming = ReconnectTiming.live,
    onNotice:        ReconnectNotice => Unit = _ => (),
    options:         SttpOptions = SttpOptions(),
  )(use: (ConnectionGeneration, ObsSession) => ReconnectDecision[A]): Either[ObsError, A] =
    runValidated(
      config        = config,
      policy        = policy,
      timing        = timing,
      onNotice      = onNotice,
      options       = options,
      makeConnector = validOptions =>
        new ReconnectConnector:
          def connect[B](attemptConfig: ObsConfig)(consume: ObsSession => B): Either[ObsError, B] =
            SttpObsClient.withBackend(
              backend         = backend,
              config          = attemptConfig,
              abortConnection = abortConnection,
              options         = validOptions,
            )(use = consume),
    )(use = use)

  private def runValidated[A](
    config:        ObsConfig,
    policy:        ReconnectPolicy,
    timing:        ReconnectTiming,
    onNotice:      ReconnectNotice => Unit,
    options:       SttpOptions,
    makeConnector: SttpOptions => ReconnectConnector,
  )(use: (ConnectionGeneration, ObsSession) => ReconnectDecision[A]): Either[ObsError, A] =
    for
      validConfig  <- config.validate
      validOptions <- options.validate
      result       <- Reconnect.run(
                  connector = makeConnector(validOptions),
                  config    = validConfig,
                  policy    = policy,
                  timing    = timing,
                  onNotice  = onNotice,
                )(use = use)
    yield result
