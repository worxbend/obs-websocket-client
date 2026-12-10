package com.worxbend.obs.websocket.client.server

import _root_.sttp.model.StatusCode
import _root_.sttp.shared.Identity
import _root_.sttp.tapir.*
import _root_.sttp.tapir.json.jsoniter.*
import _root_.sttp.tapir.server.ServerEndpoint
import _root_.sttp.tapir.swagger.bundle.SwaggerInterpreter
import com.worxbend.obs.websocket.client.util.Defect
import org.slf4j.LoggerFactory
import scala.util.control.NonFatal

private[server] object Endpoints:
  private val logger      = LoggerFactory.getLogger(getClass)
  private val unavailable = ApiFailure(message = "OBS is unavailable")

  val health: PublicEndpoint[Unit, Unit, Health, Any] = endpoint.get
    .in("health")
    .description("HTTP server liveness; does not connect to OBS.")
    .out(jsonBody[Health])

  val version: PublicEndpoint[Unit, ApiFailure, VersionInformation, Any] = endpoint.get
    .in("obs" / "version")
    .description("Read-only OBS version discovery using a connection scoped to this request.")
    .errorOut(statusCode(StatusCode.ServiceUnavailable))
    .errorOut(jsonBody[ApiFailure])
    .out(jsonBody[VersionInformation])

  def all(service: ObsReadService): List[ServerEndpoint[Any, Identity]] =
    val api = List(
      health.handleSuccess(_ => Health(status = "ok")),
      version.handle(_ => obsVersion(service = service)),
    )
    api ++ SwaggerInterpreter()
      .fromServerEndpoints[Identity](api, "OBS WebSocket client sample", BuildInfo.version)

  /** Unchecked service defects get the same redacted 503 as expected OBS failures. Logs carry only the error case or
    * the defect class: messages and OBS comments can hold peer-controlled or sensitive detail.
    */
  private def obsVersion(service: ObsReadService): Either[ApiFailure, VersionInformation] =
    try
      service.version().left.map: error =>
        logger.warn("OBS version request failed: {}", error.productPrefix)
        unavailable
    catch
      case NonFatal(cause) =>
        logger.error("OBS version request defect: {}", Defect.describe(cause = cause))
        Left(unavailable)
