package com.worxbend.obs.websocket.client

private[client] enum ResponseKind(val opcode: Int):
  case Request extends ResponseKind(opcode = SessionWire.Op.RequestResponse)
  case Batch   extends ResponseKind(opcode = SessionWire.Op.RequestBatchResponse)

  /** An admitted batch may have run some entries before failing or ending, so its failure is always ambiguous. */
  def inFlightFailure(error: ObsError): ObsError = this match
    case ResponseKind.Request => error
    case ResponseKind.Batch   => ObsError.AmbiguousBatchOutcome(cause = error)
