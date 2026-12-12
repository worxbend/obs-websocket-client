package com.worxbend.obs.websocket.client.transport.zio

import _root_.zio.Task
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
import sttp.capabilities.zio.ZioStreams
import sttp.client4.WebSocketStreamBackend

/** Opt-in reconnect over the ZIO backend. Each successful attempt invokes a fresh, explicitly identified callback.
  * Requests from old generations are never retained or resubmitted. Applications must recreate their local event
  * subscriptions inside every generation callback. The retry budget and backoff restart only when a generation's
  * callback lasts at least `policy.resetAfter`. The backend-agnostic loop lives in
  * [[com.worxbend.obs.websocket.client.reconnect.Reconnect]].
  */
object ZioReconnectingObsClient:
  /** Owned-client settings (`clientOptions`, proxy/TLS) reused for every new connection generation. `options` is
    * validated once before the first attempt; invalid options return `InvalidConfiguration` without connecting or
    * notifying `onNotice`. Each attempt opens through [[ZioObsClient.connect]] and follows its error contract.
    */
  def run[A](
    config:        ObsConfig,
    policy:        ReconnectPolicy,
    timing:        ReconnectTiming = ReconnectTiming.live,
    onNotice:      ReconnectNotice => Unit = _ => (),
    options:       ZioOptions = ZioOptions(),
    clientOptions: JdkClientOptions = JdkClientOptions(),
  )(use: (ConnectionGeneration, ObsSession) => ReconnectDecision[A]): Either[ObsError, A] =
    runWith(
      config          = config,
      policy          = policy,
      timing          = timing,
      onNotice        = onNotice,
      options         = options,
      clientOptions   = clientOptions,
      clientConnector = live,
    )(use = use)

  /** Caller-owned `WebSocketStreamBackend` reused across connection generations, including on failure; the library
    * never closes `backend`. `abortConnection` must promptly and idempotently force-close the active connection without
    * closing a shared backend, and tolerate repeated invocations across attempts. `config` and `options` are validated
    * once before the first attempt; invalid input returns `InvalidConfiguration` without connecting or notifying
    * `onNotice`. Each attempt opens through [[ZioObsClient.withBackend]] and follows its error contract.
    */
  def withBackend[A](
    backend:         WebSocketStreamBackend[Task, ZioStreams],
    config:          ObsConfig,
    abortConnection: () => Unit,
    policy:          ReconnectPolicy,
    timing:          ReconnectTiming = ReconnectTiming.live,
    onNotice:        ReconnectNotice => Unit = _ => (),
    options:         ZioOptions = ZioOptions(),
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
            ZioObsClient.withBackend(
              backend         = backend,
              config          = attemptConfig,
              abortConnection = abortConnection,
              options         = validOptions,
            )(use = consume),
    )(use = use)

  /** [[run]] with a substitutable per-attempt connector, so tests can observe what `run` forwards. */
  private[zio] def runWith[A](
    config:          ObsConfig,
    policy:          ReconnectPolicy,
    timing:          ReconnectTiming,
    onNotice:        ReconnectNotice => Unit,
    options:         ZioOptions,
    clientOptions:   JdkClientOptions,
    clientConnector: ClientConnector,
  )(use: (ConnectionGeneration, ObsSession) => ReconnectDecision[A]): Either[ObsError, A] =
    runValidated(
      config        = config,
      policy        = policy,
      timing        = timing,
      onNotice      = onNotice,
      options       = options,
      makeConnector = validOptions =>
        connector(
          options         = validOptions,
          clientOptions   = clientOptions,
          clientConnector = clientConnector,
        ),
    )(use = use)

  private def runValidated[A](
    config:        ObsConfig,
    policy:        ReconnectPolicy,
    timing:        ReconnectTiming,
    onNotice:      ReconnectNotice => Unit,
    options:       ZioOptions,
    makeConnector: ZioOptions => ReconnectConnector,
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

  private[zio] trait ClientConnector:
    def connect[A](config: ObsConfig, options: ZioOptions, clientOptions: JdkClientOptions)(
      use: ObsSession => A
    ): Either[ObsError, A]

  private val live: ClientConnector = new ClientConnector:
    def connect[A](config: ObsConfig, options: ZioOptions, clientOptions: JdkClientOptions)(
      use: ObsSession => A
    ): Either[ObsError, A] =
      ZioObsClient.connect(config = config, options = options, clientOptions = clientOptions)(use = use)

  private[zio] def connector(
    options:         ZioOptions,
    clientOptions:   JdkClientOptions,
    clientConnector: ClientConnector = live,
  ): ReconnectConnector = new ReconnectConnector:
    def connect[A](attemptConfig: ObsConfig)(consume: ObsSession => A): Either[ObsError, A] =
      clientConnector.connect(config = attemptConfig, options = options, clientOptions = clientOptions)(use = consume)
