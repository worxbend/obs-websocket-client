package com.worxbend.obs.websocket.client

import scala.annotation.tailrec

import com.worxbend.obs.websocket.client.protocol.{JsonObject, JsonValue}

/** Pure validation of submitted positions, identities and halted-result sequences. */
private[client] object BatchWire:
  def decode(
    data:     JsonObject,
    requests: Vector[PreparedRequest],
    policy:   BatchFailurePolicy,
  ): Either[ObsError, Vector[BatchResult]] =
    data
      .array(name = "results")
      .left
      .map(SessionWire.malformed)
      .flatMap: results =>
        if results.size > requests.size || (policy == BatchFailurePolicy.Continue && results.size != requests.size) then
          Left(
            ObsError
              .MalformedPayload(path = "results", message = "Batch result count does not match submitted requests")
          )
        else
          decodeEntries(requests = requests, results = results).flatMap: values =>
            verifyHaltSequence(
              values       = values,
              resultCount  = results.size,
              requestCount = requests.size,
              policy       = policy,
            )

  private def decodeEntries(
    requests: Vector[PreparedRequest],
    results:  Vector[JsonValue],
  ): Either[ObsError, Vector[BatchResult]] =
    val entries = Vector.newBuilder[BatchResult]
    entries.sizeHint(requests.size)
    @tailrec def loop(index: Int): Either[ObsError, Vector[BatchResult]] =
      if index == requests.size then Right(entries.result())
      else if index < results.size then
        decodeEntry(request = requests(index), index = index, raw = results(index)) match
          case Right(entry) =>
            val _ = entries += entry
            loop(index = index + 1)
          case Left(error) => Left(error)
      else
        val _ = entries += BatchResult.NotExecuted(requestType = requests(index).requestType)
        loop(index = index + 1)
    loop(index = 0)

  private def decodeEntry(
    request: PreparedRequest,
    index:   Int,
    raw:     JsonValue,
  ): Either[ObsError, BatchResult] = raw match
    case result: JsonObject =>
      SessionWire.responseData(data = result, expectedType = request.requestType, id = s"batch:$index") match
        case Left(error: ObsError.MalformedPayload) => Left(error)
        case response => Right(BatchResult.Completed(requestType = request.requestType, result = response))
    case _ => Left(ObsError.MalformedPayload(path = s"results[$index]", message = "Expected object"))

  private def verifyHaltSequence(
    values:       Vector[BatchResult],
    resultCount:  Int,
    requestCount: Int,
    policy:       BatchFailurePolicy,
  ): Either[ObsError, Vector[BatchResult]] =
    val firstFailure = values.indexWhere:
      case BatchResult.Completed(_, Left(_)) => true
      case _                                 => false
    if policy == BatchFailurePolicy.Halt && !haltSequenceValid(
        firstFailure = firstFailure,
        resultCount  = resultCount,
        requestCount = requestCount,
      )
    then
      Left(ObsError.MalformedPayload(path = "results", message = "Halted batch must end immediately after a failure"))
    else Right(values)

  /** A halted batch is coherent only when every request executed without a failure, or the first failure is the last
    * returned result and nothing follows it.
    */
  private def haltSequenceValid(firstFailure: Int, resultCount: Int, requestCount: Int): Boolean =
    (firstFailure >= 0 && firstFailure == resultCount - 1) || (firstFailure < 0 && resultCount == requestCount)
