package com.worxbend.obs.websocket.client.examples

import com.worxbend.obs.websocket.client.ObsError
import scala.concurrent.duration.*

/** Pending event lines are bounded; a full worker mailbox replaces older state lines and reports the loss.
  * Snapshot triggers coalesce per drained batch, with at most one request in flight. Recovery is a cumulative
  * lifetime budget, not an unbounded retry loop. Shutdown bounds cooperative request/report cancellation.
  */
final case class MonitorOptions(
  pendingCapacity:       Int = 32,
  maxOverflowRecoveries: Int = 3,
  shutdownTimeout:       FiniteDuration = 1.second,
):
  private[examples] def validate: Either[ObsError, Unit] =
    if pendingCapacity < 2 || maxOverflowRecoveries < 0 || shutdownTimeout <= Duration.Zero then
      Left(ObsError.InvalidConfiguration(message =
        "Monitor needs capacity >= 2, nonnegative recoveries, and positive shutdown deadline"
      ))
    else Right(())
