package com.worxbend.obs.websocket.client

import scala.concurrent.duration.*

import com.worxbend.obs.websocket.client.protocol.enums.RequestStatus

/** Explicit bounded retry of server NotReady rejections, never uncertain transport failures. Construction does not
  * validate: an invalid policy is rejected with `ObsError.InvalidConfiguration` when it is used, by
  * [[ObsConfig.validate]] or by the readiness request. All attempts share the request timeout as one budget; running out
  * returns `ObsError.Timeout`.
  *
  * @param maxAttempts
  *   total attempts including the first; 1 disables retry; must be positive
  * @param delay
  *   fixed pause before each retry, no backoff; must be nonnegative
  */
final case class ReadinessPolicy(maxAttempts: Int = 3, delay: FiniteDuration = 100.millis):
  private[client] def validate: Either[ObsError, Unit] =
    if maxAttempts <= 0 || delay < Duration.Zero then
      Left(ObsError.InvalidConfiguration(message = "Readiness attempts must be positive and delay nonnegative"))
    else Right(())

object ReadinessPolicy:
  /** OBS `NotReady` request status: the server cannot serve the request yet. */
  private[client] val NotReadyCode: Int = RequestStatus.NotReady.value.toInt

  /** Only an explicit `NotReady` rejection is worth retrying. */
  private[client] def isRetryable(result: Either[ObsError, ?]): Boolean = result match
    case Left(ObsError.RequestRejected(_, _, NotReadyCode, _)) => true
    case _                                                     => false

  /** One rejection for raw and unreviewed requests asking for readiness retries. */
  private[client] val unsupportedRequest: ObsError =
    ObsError.InvalidConfiguration(message = "Readiness retries require a reviewed typed read request")

  /** Reviewed read operations only; raw extension requests and mutations cannot opt in. */
  val supportedRequests: Set[String] = Set(
    "GetVersion",
    "GetStats",
    "GetSceneList",
    "GetInputList",
    "GetCurrentProgramScene",
    "GetCurrentPreviewScene",
    "GetRecordStatus",
    "GetStreamStatus",
    "GetStudioModeEnabled",
  )
