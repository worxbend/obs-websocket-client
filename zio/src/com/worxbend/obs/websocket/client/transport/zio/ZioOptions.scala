package com.worxbend.obs.websocket.client.transport.zio

import com.worxbend.obs.websocket.client.transport.{HandshakeHeaders, TransportDeadlines}
import com.worxbend.obs.websocket.client.ObsError
import scala.concurrent.duration.FiniteDuration

/** Per-connection options for the ZIO transport.
  *
  * `headers` are sent on the WebSocket upgrade request; their values are never rendered by `toString`.
  *
  * Transport write deadline includes backend serialization; timing out destroys this connection. `readIdleTimeout` is
  * opt-in liveness detection: when set, any receive that waits longer than the deadline for wire traffic — including a
  * stall between the fragments of one message — fails with a retryable timeout and destroys the connection, so
  * half-open connections (lost FIN, NAT timeout) engage `ReconnectPolicy` classification instead of stalling forever.
  */
final case class ZioOptions(
  writeTimeout:    FiniteDuration = ZioOptions.DefaultWriteTimeout,
  headers:         HandshakeHeaders = HandshakeHeaders.empty,
  readIdleTimeout: Option[FiniteDuration] = None,
):
  /** Returns `Right(this)`, or `InvalidConfiguration` when a configured deadline is not positive. */
  def validate: Either[ObsError, ZioOptions] =
    TransportDeadlines.validate(write = writeTimeout, readIdle = readIdleTimeout).map(_ => this)

  override def toString: String =
    s"ZioOptions(writeTimeout=$writeTimeout, headers=<redacted>, readIdleTimeout=$readIdleTimeout)"

object ZioOptions:
  /** Single source for the transport write deadline default, shared with the transport constructor. */
  val DefaultWriteTimeout: FiniteDuration = TransportDeadlines.DefaultWrite
