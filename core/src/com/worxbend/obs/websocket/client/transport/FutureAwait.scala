package com.worxbend.obs.websocket.client.transport

import java.util.concurrent.CountDownLatch
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

/** Parks the calling (virtual) thread on a future, shared by the effect-backend runners. */
private[client] object FutureAwait:
  /** Blocks until `future` completes and returns its outcome. The wait stays interruptible; each caller owns its own
    * interrupt handling.
    */
  def park[A](future: Future[A]): Try[A] =
    if Thread.interrupted() then throw new InterruptedException()
    future.value match
      case Some(outcome) => outcome
      case None          =>
        val completion      = new CountDownLatch(1)
        var outcome: Try[A] = null
        future.onComplete { result =>
          outcome = result
          completion.countDown()
        }(using ExecutionContext.parasitic)
        completion.await()
        outcome
