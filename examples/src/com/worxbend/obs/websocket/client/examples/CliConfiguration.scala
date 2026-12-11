package com.worxbend.obs.websocket.client.examples

import com.worxbend.obs.websocket.client.{ObsConfig, PasswordProvider}
import scala.collection.immutable.NumericRange

/** Shared CLI resolution: the first argument names the endpoint, `OBS_WS_PASSWORD` supplies the password. */
private[examples] object CliConfiguration:
  private val DefaultUri = "ws://localhost:4455"

  def fromCli(args: Array[String], environment: Map[String, String]): ObsConfig =
    ObsConfig(
      uri = args.headOption.getOrElse(DefaultUri),
      // A blank password (e.g. an empty OBS_WS_PASSWORD) means no authentication, matching ObsSettings.
      passwordProvider = PasswordProvider.fixedNonBlank(value = environment.get("OBS_WS_PASSWORD")),
    )

  /** Exits only on failure, so embedders and tests keep the JVM on success. */
  def exitOnFailure(status: Int): Unit = if status != 0 then sys.exit(status)

  /** Escapes peer-controlled text for a terminal: ISO control characters and bidirectional embedding, override and
    * isolate controls render as visible `\\uXXXX`, so an OBS payload cannot inject escape sequences or reorder output.
    */
  private[examples] def printable(text: String): String =
    text.flatMap(char => if isUnsafeForTerminal(char = char) then f"\\u${char.toInt}%04x" else char.toString)

  private def isUnsafeForTerminal(char: Char): Boolean =
    Character.isISOControl(char) || BidiEmbeddings.contains(char) || BidiIsolates.contains(char)

  private val BidiEmbeddings: NumericRange.Inclusive[Char] = '\u202a' to '\u202e'
  private val BidiIsolates: NumericRange.Inclusive[Char]   = '\u2066' to '\u2069'
