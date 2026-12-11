package com.worxbend.obs.websocket.client

import com.worxbend.obs.websocket.client.protocol.*
import com.worxbend.obs.websocket.client.protocol.enums.WebSocketOpCode

private[client] object SessionWire:
  /** obs-websocket 5.x opcodes the session sends and matches on, taken from the generated protocol enum. */
  object Op:
    val Hello: Int                = WebSocketOpCode.Hello.value.toInt
    val Identify: Int             = WebSocketOpCode.Identify.value.toInt
    val Identified: Int           = WebSocketOpCode.Identified.value.toInt
    val Reidentify: Int           = WebSocketOpCode.Reidentify.value.toInt
    val Event: Int                = WebSocketOpCode.Event.value.toInt
    val Request: Int              = WebSocketOpCode.Request.value.toInt
    val RequestResponse: Int      = WebSocketOpCode.RequestResponse.value.toInt
    val RequestBatch: Int         = WebSocketOpCode.RequestBatch.value.toInt
    val RequestBatchResponse: Int = WebSocketOpCode.RequestBatchResponse.value.toInt

  /** Correlation key of requests, batches and their responses. */
  val RequestIdField: String = "requestId"

  /** Request (op 6) envelope. */
  def request(requestType: String, id: String, data: JsonObject): WireMessage =
    WireMessage(
      op   = Op.Request,
      data = JsonObject(
        fields = Map(
          "requestType"  -> JsonValue.Str(value = requestType),
          RequestIdField -> JsonValue.Str(value = id),
          "requestData"  -> data,
        )
      ),
    )

  /** RequestBatch (op 8) envelope over already prepared batch entries. */
  def requestBatch(
    id:            String,
    failurePolicy: BatchFailurePolicy,
    execution:     BatchExecution,
    entries:       Vector[JsonObject],
  ): WireMessage =
    WireMessage(
      op   = Op.RequestBatch,
      data = JsonObject(
        fields = Map(
          RequestIdField  -> JsonValue.Str(value = id),
          "haltOnFailure" -> JsonValue.Bool(value = failurePolicy == BatchFailurePolicy.Halt),
          "executionType" -> JsonValue.Num(value = BigDecimal(execution.wireValue)),
          "requests"      -> JsonValue.Arr(value = entries),
        )
      ),
    )

  /** Reidentify (op 3) envelope carrying the new subscription mask. */
  def reidentify(mask: EventSubscriptions): WireMessage =
    WireMessage(
      op   = Op.Reidentify,
      data = JsonObject(fields = Map("eventSubscriptions" -> JsonValue.Num(value = BigDecimal(mask.value)))),
    )

  /** GetVersion `availableRequests`: every element must be a request name. */
  def availableRequests(version: JsonObject): Either[ObsError, Set[String]] =
    version
      .array(name = "availableRequests")
      .left
      .map(malformed)
      .flatMap: values =>
        values.foldLeft[Either[ObsError, Set[String]]](Right(Set.empty)):
          case (acc, JsonValue.Str(value)) => acc.map(_ + value)
          case (_, _)                      =>
            Left(ObsError.MalformedPayload(path = "availableRequests", message = "Expected request names"))

  /** A byte-limit rejection means the frame never reached the parser; keep it distinct from malformed input. */
  def malformed(error: ProtocolError): ObsError = error match
    case ProtocolError.SizeLimit => ObsError.MessageTooLarge(message = "Incoming message exceeds configured byte limit")
    case other                   => ObsError.MalformedPayload(path = other.path, message = other.message)

  /** Local pre-send catalog validation is not a wire failure. */
  def invalid(error: ProtocolError): ObsError = ObsError.InvalidRequest(path = error.path, message = error.message)

  /** Event (op 5) envelope rest after eventType: eventIntent must be a nonnegative whole mask; eventData, absent =
    * empty, else must be an object. Returns eventData. No wrapper allocated: hot path.
    */
  def eventData(event: JsonObject): Either[ObsError, JsonObject] =
    event
      .required(name = "eventIntent", codec = ValueCodec.number)
      .left
      .map(malformed)
      .flatMap: intent =>
        if !intent.isWhole || intent < 0 then
          Left(
            ObsError.MalformedPayload(
              path    = "eventIntent",
              message = "Expected a nonnegative integer subscription mask",
            )
          )
        else
          // Raw lookup: eventData errors report paths relative to eventData itself, deliberately.
          event.fields.get("eventData") match
            case None                    => Right(JsonObject.empty)
            case Some(value: JsonObject) => Right(value)
            case _ => Left(ObsError.MalformedPayload(path = "eventData", message = "Expected object"))

  // Errors from `data` accessors carry the `$.d.` prefix from Protocol.decode; locally built errors use relative paths.
  def responseData(data: JsonObject, expectedType: String, id: String): Either[ObsError, JsonObject] =
    for
      actualType <- data.string(name = "requestType").left.map(malformed)
      _          <-
        if actualType == expectedType then Right(())
        else Left(ObsError.MalformedPayload(path = "requestType", message = "Response type does not match request"))
      status  <- data.obj(name = "requestStatus").left.map(malformed)
      success <- status.boolean(name = "result").left.map(malformed)
      code    <- status.int(name = "code").left.map(malformed)
      comment <- status.optionalString(name = "comment").left.map(malformed)
      result  <-
        if !success then
          Left(ObsError.RequestRejected(requestType = actualType, requestId = id, code = code, comment = comment))
        else
          data.fields.get("responseData") match
            case None                    => Right(JsonObject.empty)
            case Some(value: JsonObject) => Right(value)
            case _ => Left(ObsError.MalformedPayload(path = "responseData", message = "Expected object"))
    yield result
