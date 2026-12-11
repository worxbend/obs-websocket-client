package com.worxbend.obs.websocket.client.transport.sttp

import com.worxbend.obs.websocket.client.protocol.Event
import com.worxbend.obs.websocket.client.reconnect.{ReconnectDecision, ReconnectPolicy}
import com.worxbend.obs.websocket.client.{Next, ObsConfig, ObsError}
import munit.FunSuite

class ReconnectingObsClientSuite extends FunSuite:
  test("documented event-recovery example compiles and validates config before connecting"):
    def nextSceneChange(config: ObsConfig): Either[ObsError, Event] =
      ReconnectPolicy
        .create()
        .flatMap: policy =>
          ReconnectingObsClient.run(config = config, policy = policy): (_, session) =>
            session.withEvents(eventTypes = Set("CurrentProgramSceneChanged"))(use = _.next()) match
              case Right(Next.Item(event))   => ReconnectDecision.Complete(value = event)
              case Right(Next.Failed(error)) =>
                ReconnectDecision.Retry(cause = error, desiredSubscriptions = config.eventSubscriptions)
              case Right(Next.Ended) =>
                ReconnectDecision.Retry(cause = ObsError.Closed, desiredSubscriptions = config.eventSubscriptions)
              case Left(error) =>
                ReconnectDecision.Retry(cause = error, desiredSubscriptions = config.eventSubscriptions)
    assertEquals(
      nextSceneChange(config = ObsConfig(uri = "http://invalid")),
      Left(
        ObsError.InvalidConfiguration(message = "Expected ws/wss URI with host, without credentials, query or fragment")
      ),
    )
