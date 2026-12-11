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

  /** Drops counted for `id` while it is registered; zero for an unknown id. */
  def losses(id: String): Long = entries.get(id).fold(0L)(_.dropped.get())

  /** Full buffer drops newest and counts it; a closed channel counts nothing. */
  def publish(event: SessionDiagnostic): Unit =
    entries.valuesIterator.foreach: entry =>
      if entry.channel.trySendOrClosed(event) == false then entry.dropped.incrementAndGet().discard

  /** Clean termination: observers complete silently. */
  def close(): Unit = entries.valuesIterator.foreach(_.channel.doneOrClosed().discard)

  /** Session failure: observers learn the concrete error, terminated exactly like event subscriptions. */
  def fail(error: ObsError): Unit =
    entries.valuesIterator.foreach(_.channel.errorOrClosed(SessionTerminated(error)).discard)
