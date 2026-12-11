package com.worxbend.obs.websocket.client.transport.pekko

import org.apache.pekko.actor.ActorSystem
import ox.{timeoutOption, useInScope, ResourceScope}
import scala.concurrent.duration.*

/** Lifecycle of the actor systems this library creates and owns: unique naming, scoped acquisition and bounded
  * termination. Caller-owned systems never pass through here.
  */
private[pekko] object OwnedActorSystem:
  /** Name prefix of every actor system this client owns; tests match live threads against it. */
  val SystemNamePrefix: String = "obs-websocket-client-pekko-"

  /** Bounds the termination wait at scope exit; see [[shutdown]]. */
  val TerminationTimeout: FiniteDuration = 5.seconds

  private val SystemIds = new java.util.concurrent.atomic.AtomicLong(0)

  def newName(): String =
    s"$SystemNamePrefix${SystemIds.incrementAndGet()}"

  /** Create an owned actor system that terminates, with a bounded wait, when the enclosing scope closes. */
  def acquire()(using ResourceScope): ActorSystem =
    useInScope(ActorSystem(name = newName()))(shutdown(_))

  /** Termination normally completes in milliseconds; the bounded await exists so a wedged actor system cannot pin the
    * closing scope forever. After expiry the scope proceeds and termination continues in the background.
    */
  def shutdown(system: ActorSystem, timeout: FiniteDuration = TerminationTimeout): Unit =
    val _ = system.terminate()
    val _ = timeoutOption(timeout)(PekkoRunner.await(future = system.whenTerminated))
