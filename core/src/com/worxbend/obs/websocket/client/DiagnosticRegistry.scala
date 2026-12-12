package com.worxbend.obs.websocket.client

import ox.channels.Channel
import ox.discard
import java.util.concurrent.atomic.AtomicLong

/** One diagnostic subscriber: its channel and the drop counter it owns. */
final private[client] case class DiagnosticEntry(channel: Channel[SessionDiagnostic], dropped: AtomicLong)

/** All access is confined to SessionLogic's actor. Each subscriber owns its drop counter, so counts outlive the entry. */
final private[client] case class DiagnosticRegistry(entries: Map[String, DiagnosticEntry] = Map.empty):
  def contains(id: String): Boolean = entries.contains(id)

  def added(id: String, channel: Channel[SessionDiagnostic], dropped: AtomicLong): DiagnosticRegistry =
    copy(entries = entries.updated(id, DiagnosticEntry(channel = channel, dropped = dropped)))

  /** Some only when `owner` is the channel registered under `id`, so a stale owner cannot remove a newer entry. */
  def removed(id: String, owner: Channel[SessionDiagnostic]): Option[DiagnosticRegistry] =
    entries.get(id).filter(_.channel eq owner).map(_ => copy(entries = entries - id))

  /** Full buffer drops newest and counts it; a closed channel counts nothing. */
  def publish(event: SessionDiagnostic): Unit =
    entries.valuesIterator.foreach: entry =>
      entry.channel.trySendOrClosed(event) match
        case false => entry.dropped.incrementAndGet().discard
        case _     => ()

  /** Clean termination: observers complete silently. */
  def close(): Unit = entries.valuesIterator.foreach(_.channel.doneOrClosed().discard)

  /** Session failure: observers learn the concrete error, terminated exactly like event subscriptions. */
  def fail(error: ObsError): Unit =
    entries.valuesIterator.foreach(_.channel.errorOrClosed(SessionTerminated(error = error)).discard)
