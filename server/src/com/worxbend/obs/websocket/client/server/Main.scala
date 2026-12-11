package com.worxbend.obs.websocket.client.server

import java.net.{InetAddress, UnknownHostException, URI}
import java.nio.file.Paths
import ox.*
import org.slf4j.LoggerFactory
import pureconfig.ConfigSource
import _root_.sttp.tapir.server.netty.sync.{NettySyncServer, NettySyncServerBinding}

/** Local HTTP sample with a loopback bind by default.
  *
  * `OxApp`: SIGINT/SIGTERM hook interrupts root scope, so `useInScope` release stops Netty before JVM exit.
  */
object Main extends OxApp:
  private val logger = LoggerFactory.getLogger(getClass)

  /** An optional first argument names a HOCON configuration file; the standard source applies otherwise. */
  def run(args: Vector[String])(using Ox): ExitCode =
    serve(config = Configuration.read(source = configSource(args = args)))
    ExitCode.Success

  private[server] def configSource(args: Seq[String]): ConfigSource =
    args.headOption.fold(ConfigSource.default)(path => ConfigSource.file(Paths.get(path)))

  private[server] def serve(config: Configuration)(using Ox): Unit =
    val binding = start(http = config.http, service = ObsReadService.live(config = config.obs.clientConfig))
    logger.info("Swagger UI: {}", swaggerUrl(host = config.http.host, port = binding.port))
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

  /** Wildcard binds are reachable through loopback; URI rendering brackets IPv6 hosts. A host that fails to resolve
    * renders as configured, so a log line never tears down a server that is already bound.
    */
  private[server] def swaggerUrl(host: String, port: Int): String =
    val reachable = if isAnyLocal(host = host) then "127.0.0.1" else host
    new URI("http", null, reachable, port, "/docs", null, null).toString

  private def isAnyLocal(host: String): Boolean =
    try InetAddress.getByName(host).isAnyLocalAddress
    catch case _: (UnknownHostException | SecurityException) => false
