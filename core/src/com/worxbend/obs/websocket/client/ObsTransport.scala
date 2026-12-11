package com.worxbend.obs.websocket.client

/** Supported extension point for custom transports and deterministic test peers. The session owns one transport, runs
  * one reader that calls [[receive]], never overlaps two [[send]] calls, and calls [[close]] on shutdown.
  *
  * A transport aggregates text fragments and enforces its frame byte limit in both directions. An unchecked exception
  * thrown by [[receive]] or [[send]] is a transport defect: the session fails with a non-retryable
  * `ObsError.InternalError` naming the exception's class (never its message) instead of stalling silently. Interruption
  * is never swallowed.
  */
trait ObsTransport:
  /** Blocks interruptibly until one complete, aggregated text message arrives. Any `Left` ends the session. An inbound
    * message over the byte limit must also stop reading and destroy the connection, not just fail the call.
    */
  def receive(): Either[ObsError, String]

  /** Sends one complete text message, interruptibly. `Left(ObsError.MessageTooLarge)` is a deterministic local
    * rejection, such as an encoded frame over the byte limit: the session fails only that request or batch and keeps
    * running. Any other `Left` ends the session.
    */
  def send(text: String): Either[ObsError, Unit]

  /** Bounded and idempotent: a second call is safe. `close` may be called from another thread while one [[send]] and
    * one [[receive]] are in flight; it must be safe in that case and must unblock both promptly. Interruption is never
    * swallowed. Nonfatal exceptions from `close` are suppressed to preserve the session result; custom transports must
    * still release their resources before throwing.
    */
  def close(): Unit
