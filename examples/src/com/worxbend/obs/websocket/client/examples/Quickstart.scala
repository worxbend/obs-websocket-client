package com.worxbend.obs.websocket.client.examples

import com.worxbend.obs.websocket.client.{ObsConfig, ObsError, ObsSession}
import com.worxbend.obs.websocket.client.protocol.requests.{
  GetSceneList,
  GetSceneListResponse,
  GetVersion,
  GetVersionResponse,
}
import com.worxbend.obs.websocket.client.transport.sttp.SttpObsClient

/** Read-only recipes; executing these never starts streaming or changes scenes. */
object Quickstart:
  def discover(session: ObsSession): Either[ObsError, (GetVersionResponse, GetSceneListResponse)] =
    for
      version <- session.request(request = GetVersion())
      scenes  <- session.request(request = GetSceneList())
    yield (version, scenes)

  def run(config: ObsConfig): Either[ObsError, (GetVersionResponse, GetSceneListResponse)] =
    SttpObsClient.connect(config = config)(use = discover).flatten

  def configuration(args: Array[String], environment: Map[String, String]): ObsConfig =
    CliConfiguration.fromCli(args = args, environment = environment)

  /** Execute the CLI without terminating its process, so embedders and tests can inspect the status. */
  private[examples] def execute(args: Array[String], environment: Map[String, String]): Int =
    run(config = configuration(args = args, environment = environment)) match
      case Right((version, scenes)) =>
        println(CliConfiguration.printable(text = s"OBS ${version.obsVersion}: ${scenes.scenes.size} scenes"))
        0
      case Left(error) =>
        Console.err.println(CliConfiguration.printable(text = s"OBS connection failed: $error"))
        1

  def main(args: Array[String]): Unit =
    CliConfiguration.exitOnFailure(status = execute(args = args, environment = sys.env))
