package com.worxbend.obs.websocket.client.server

import com.worxbend.obs.websocket.client.ObsConfig
import java.net.{InetAddress, URI}
import java.nio.file.Paths
import ox.{never, useInScope, ExitCode, Ox, OxApp}
import org.slf4j.LoggerFactory
import pureconfig.ConfigSource
import _root_.sttp.tapir.server.netty.sync.{NettySyncServer, NettySyncServerBinding}

/** Local HTTP sample with a loopback bind by default.
  *
  * `OxApp`: SIGINT/SIGTERM hook interrupts root scope, so `useInScope` release stops Netty before JVM exit.
  */
object Main extends OxApp:
  private val logger = LoggerFactory.getLogger(getClass)

  /** An optional first argument names a HOCON configuration file; the standard source applies otherwise. Invalid
    * configuration logs only the error case, never source or secret values, and exits with status 1.
    */
  def run(args: Vector[String])(using Ox): ExitCode =
    Configuration.load(source = configSource(args = args)) match
      case Left(error) =>
        logger.error("Invalid server configuration: {}", error)
        ExitCode.Failure(exitCode = 1)
      case Right(config) => serve(config = config)

  private[server] def configSource(args: Seq[String]): ConfigSource =
    args.headOption.fold(ConfigSource.default)(path => ConfigSource.file(Paths.get(path)))

  /** Blocks until the enclosing scope is interrupted; Netty stops in the scope release. */
  private[server] def serve(config: Configuration)(using Ox): Nothing =
    val binding = start(http = config.http, service = ObsReadService.live(config = config.obs.clientConfig))
    logger.info("Swagger UI: {}", swaggerUrl(host = config.http.host, port = binding.port))
    if !ObsConfig.isLoopbackHost(host = config.http.host) then
      logger.warn(
        "HTTP endpoints are unauthenticated and bound to non-loopback host {}; /obs/version uses the configured OBS credentials",
        config.http.host,
      )
    never

  /** Binds Netty to `http` and stops it when the enclosing scope ends. */
  private[server] def start(http: HttpConfig, service: ObsReadService)(using Ox): NettySyncServerBinding =
    useInScope(
      NettySyncServer()
        .host(http.host)
        .port(http.port)
        .addEndpoints(Endpoints.all(service = service))
        .start()
    )(_.stop())

  /** Wildcard binds are reachable through loopback; URI rendering brackets IPv6 hosts. Only IP literals are inspected,
    * so no DNS lookup runs here; a host name renders as configured.
    */
  private[server] def swaggerUrl(host: String, port: Int): String =
    val reachable = if isAnyLocal(host = host) then "127.0.0.1" else host
    new URI("http", null, reachable, port, "/docs", null, null).toString

  private def isAnyLocal(host: String): Boolean =
    val bare = host.stripPrefix("[").stripSuffix("]")
    try InetAddress.ofLiteral(bare).isAnyLocalAddress
    catch case _: IllegalArgumentException => false
