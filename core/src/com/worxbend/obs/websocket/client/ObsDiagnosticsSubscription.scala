package com.worxbend.obs.websocket.client

import ox.channels.Channel
import ox.flow.Flow

/** Scoped best-effort metadata stream. A slow consumer drops new records; counters remain complete. A session failure
  * surfaces as its concrete `ObsError`; a clean close or unsubscribe completes the stream silently.
  */
final class ObsDiagnosticsSubscription private[client] (channel: Channel[SessionDiagnostic], losses: () => Long):
  /** `Next.Ended` on clean close or unsubscribe; `Next.Failed` carries the concrete session failure. */
  def next(): Next[SessionDiagnostic] = Next.receive(channel = channel)

  /** Clean closure completes silently; a concrete failure is emitted once before completion. */
  def flow: Flow[Either[ObsError, SessionDiagnostic]] = Next.drain(read = () => next())

  /** Total records dropped because the consumer fell behind; session counters remain complete. */
  def droppedDiagnostics: Long = losses()
