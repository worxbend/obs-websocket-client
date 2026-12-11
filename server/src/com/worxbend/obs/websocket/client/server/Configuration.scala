package com.worxbend.obs.websocket.client.server

import pureconfig.{ConfigReader, ConfigSource}

private[server] enum ConfigurationError:
  case MissingOrMalformed, InvalidHttpHost, InvalidHttpPort, InvalidObsSettings

final private[server] case class Configuration(http: HttpConfig, obs: ObsSettings) derives ConfigReader

private[server] object Configuration:
  private val MaxPort = 65535

  /** Loading is explicit so applications and tests can supply an alternate HOCON source. */
  def load(source: ConfigSource): Either[ConfigurationError, Configuration] =
    source.load[Configuration].left.map(_ => ConfigurationError.MissingOrMalformed).flatMap(validated)

  /** Checks run host, port, then OBS settings, so the first invalid section names the error. */
  private def validated(config: Configuration): Either[ConfigurationError, Configuration] =
    val normalized = config.copy(http = config.http.copy(host = config.http.host.trim))
    if normalized.http.host.isEmpty then Left(ConfigurationError.InvalidHttpHost)
    else if normalized.http.port < 0 || normalized.http.port > MaxPort then Left(ConfigurationError.InvalidHttpPort)
    else normalized.obs.clientConfig.validate.left.map(_ => ConfigurationError.InvalidObsSettings).map(_ => normalized)

  /** Invalid startup configuration is terminal; diagnostics never render the source or secret values. */
  def read: Configuration = read(source = ConfigSource.default)

  def read(source: ConfigSource): Configuration = load(source = source).fold(
    error => throw new IllegalArgumentException(s"Invalid server configuration: $error"),
    identity,
  )
