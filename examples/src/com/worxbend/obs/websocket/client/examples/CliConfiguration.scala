package com.worxbend.obs.websocket.client.examples

import com.worxbend.obs.websocket.client.{ObsConfig, PasswordProvider}

/** Shared CLI resolution: the first argument names the endpoint, `OBS_WS_PASSWORD` supplies the password. */
private[examples] object CliConfiguration:
  private val DefaultUri = "ws://localhost:4455"

  def fromCli(args: Array[String], environment: Map[String, String]): ObsConfig =
    ObsConfig(
      uri = args.headOption.getOrElse(DefaultUri),
      // A blank password (e.g. an empty OBS_WS_PASSWORD) means no authentication, matching ObsSettings.
      passwordProvider = PasswordProvider.fixed(value = environment.get("OBS_WS_PASSWORD").filter(_.trim.nonEmpty)),
    )

  /** Exits only on failure, so embedders and tests keep the JVM on success. */
  def exitOnFailure(status: Int): Unit = if status != 0 then sys.exit(status)
