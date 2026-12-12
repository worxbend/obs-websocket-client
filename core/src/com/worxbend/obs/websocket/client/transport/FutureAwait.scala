package com.worxbend.obs.websocket.client.transport

import java.util.concurrent.LinkedBlockingQueue
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

/** Parks the calling (virtual) thread on a future, shared by the effect-backend runners. */
private[client] object FutureAwait:
  /** Blocks until `future` completes and returns its outcome. The wait stays interruptible; each caller owns its own
    * interrupt handling.
    */
  def park[A](future: Future[A]): Try[A] =
    val completion = new LinkedBlockingQueue[Try[A]]()
    future.onComplete { result =>
      val _ = completion.offer(result)
    }(using ExecutionContext.parasitic)
    completion.take()
