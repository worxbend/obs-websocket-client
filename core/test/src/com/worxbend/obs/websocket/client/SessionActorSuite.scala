package com.worxbend.obs.websocket.client

import com.worxbend.obs.websocket.client.protocol.*
import munit.FunSuite
import ox.*
import ox.channels.{Actor, Channel}
import scala.concurrent.duration.*

/** Direct actor-wiring tests for [[SessionLogic]] hosted behind [[ObsSession]]. */
class SessionActorSuite extends FunSuite:
  private val interruptedRegistrationId: String = "interrupted-registration"
  private val config: ObsConfig                 = ObsConfig()

  test("a defective bookkeeping tell does not kill the session"):
    supervised:
      val logic = Actor.create(
        new SessionLogic(
          config                 = config,
          authenticationPassword = None,
          outgoing               = Channel.buffered[WireMessage](1),
          identified             = Channel.buffered[Either[ObsError, ConnectionMetadata]](1),
        )
      )
      val session =
        new ObsSession(
          metadata =
            ConnectionMetadata(obsWebSocketVersion = "5.6.3", negotiatedRpcVersion = 1, availableRequests = Set.empty),
          config       = config,
          dependencies = SessionDependencies.live,
          logic        = logic,
        )
      session.tellSafely(_ => throw new IllegalStateException("bookkeeping defect"))
      assertEquals(session.state, Right(ConnectionState.AwaitingHello))

  test("an interrupted registration cannot orphan a pending request entry"):
    supervised:
      val outgoing   = Channel.buffered[WireMessage](4)
      val identified = Channel.buffered[Either[ObsError, ConnectionMetadata]](1)
      val logic      = Actor.create(
        new SessionLogic(config = config, authenticationPassword = None, outgoing = outgoing, identified = identified)
      )
      val session = new ObsSession(
        metadata =
          ConnectionMetadata(obsWebSocketVersion = "5.6.3", negotiatedRpcVersion = 1, availableRequests = Set.empty),
        config       = config,
        dependencies = SessionDependencies(nextRequestId = () => interruptedRegistrationId),
        logic        = logic,
      )
      // Drive the handshake so a registration can succeed.
      logic
        .ask(
          _.incoming(
            message = WireMessage(
              op   = 0,
              data = JsonObject(
                fields = Map(
                  "rpcVersion"          -> JsonValue.Num(value = BigDecimal(1)),
                  "obsWebSocketVersion" -> JsonValue.Str(value = "5.6.3"),
                )
              ),
            )
          )
        )
        .discard
      outgoing.receive().discard // Identify
      logic
        .ask(
          _.incoming(message =
            WireMessage(
              op   = 2,
              data = JsonObject(fields = Map("negotiatedRpcVersion" -> JsonValue.Num(value = BigDecimal(1)))),
            )
          )
        )
        .discard
      identified.receive().discard
      // Stall the actor so the register invocation queues behind the blocked one.
      val entered = Channel.buffered[Unit](1)
      val release = Channel.buffered[Unit](1)
      val stalled = fork:
        logic.ask: _ =>
          entered.send(())
          release.receive()
      entered.receive()
      // The register ask is enqueued but still unprocessed when the timeout interrupts the caller.
      assertEquals(timeoutOption(500.millis)(session.rawRequest(requestType = "Probe")), None)
      release.send(())
      stalled.join()
      // The queued registration was admitted before its own long budget expired; unconditional FIFO cleanup
      // removed that exact owner and records its cancellation even though the original ask was interrupted.
      val orphaned = outgoing.receive()
      assertEquals(orphaned.data.string(name = "requestId"), Right(s"$interruptedRegistrationId:1"))
      assertEquals(logic.ask(_.canSend(message = orphaned)), false)
      val stats = logic.ask(_.statistics)
      assertEquals((stats.completedRequests, stats.failedRequests), (1L, 1L))
      assert(stats.requestElapsedNanos > 0L)
