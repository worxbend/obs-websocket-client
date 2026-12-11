package com.worxbend.obs.websocket.client.transport.fs2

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

/** Opt-in reconnect over the fs2 backend. Each successful attempt invokes a fresh, explicitly identified callback.
  * Requests from old generations are never retained or resubmitted. Applications must recreate their local event
  * subscriptions inside every generation callback. The retry budget and backoff restart only when a generation's
  * callback lasts at least `policy.resetAfter`; see [[com.worxbend.obs.websocket.client.reconnect.Reconnect]]. The
  * backend-agnostic loop lives in [[com.worxbend.obs.websocket.client.reconnect.Reconnect]].
  */
object Fs2ReconnectingObsClient:
  /** Owned-client settings (`clientOptions`, proxy/TLS) reused for every new connection generation. `options` is
    * validated once before the first attempt; invalid options return `InvalidConfiguration` without connecting or
    * notifying `onNotice`. Each attempt opens through [[Fs2ObsClient.connect]] and follows its error contract.
    */
  def run[A](
    config:        ObsConfig,
    policy:        ReconnectPolicy,
    timing:        ReconnectTiming = ReconnectTiming.live,
    onNotice:      ReconnectNotice => Unit = _ => (),
    options:       Fs2Options = Fs2Options(),
    clientOptions: JdkClientOptions = JdkClientOptions(),
  )(use: (ConnectionGeneration, ObsSession) => ReconnectDecision[A]): Either[ObsError, A] =
    runWith(
      config        = config,
      policy        = policy,
      timing        = timing,
      onNotice      = onNotice,
      options       = options,
      clientOptions = clientOptions,
      factory       = live,
    )(use = use)

  /** [[run]] with a substitutable per-attempt connector, so tests can observe what `run` forwards. */
  private[fs2] def runWith[A](
    config:        ObsConfig,
    policy:        ReconnectPolicy,
    timing:        ReconnectTiming,
    onNotice:      ReconnectNotice => Unit,
    options:       Fs2Options,
    clientOptions: JdkClientOptions,
    factory:       ClientConnector,
  )(use: (ConnectionGeneration, ObsSession) => ReconnectDecision[A]): Either[ObsError, A] =
    options.validate.flatMap: validOptions =>
      Reconnect.run(
        connector = connector(options = validOptions, clientOptions = clientOptions, factory = factory),
        config    = config,
        policy    = policy,
        timing    = timing,
        onNotice  = onNotice,
      )(use = use)

  private[fs2] trait ClientConnector:
    def connect[A](config: ObsConfig, options: Fs2Options, clientOptions: JdkClientOptions)(
      use: ObsSession => A
    ): Either[ObsError, A]

  private val live: ClientConnector = new ClientConnector:
    def connect[A](config: ObsConfig, options: Fs2Options, clientOptions: JdkClientOptions)(
      use: ObsSession => A
    ): Either[ObsError, A] =
      Fs2ObsClient.connect(config = config, options = options, clientOptions = clientOptions)(use = use)

  private[fs2] def connector(
    options:       Fs2Options,
    clientOptions: JdkClientOptions,
    factory:       ClientConnector = live,
  ): ReconnectConnector = new ReconnectConnector:
    def connect[A](attemptConfig: ObsConfig)(consume: ObsSession => A): Either[ObsError, A] =
      factory.connect(config = attemptConfig, options = options, clientOptions = clientOptions)(use = consume)
