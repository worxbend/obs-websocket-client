# Getting started

Scala 3 library for OBS WebSocket 5.x / RPC 1. Java 25 is required. Released versions are on Maven Central; see [backends](guides/backends.md) for coordinates and [releases](releases.md) for status.

For a complete read-only workflow with a runnable companion, see [Connect to OBS and read version and scenes](guides/read-version-and-scenes.md).

## Prepare OBS

Enable the WebSocket server in OBS Studio's Tools menu and obtain its password. The usual local URL is `ws://localhost:4455`. Use a disposable scene collection for tests. This client never starts recording or streaming during its normal test suite.

## Build locally

```sh
./mill --no-server '{protocol,core,sttp,okhttp,zio,fs2,pekko}.publishLocal'
./mill --no-server examples.run
```

The wrapper downloads pinned Mill and Java versions. Set `OBS_WS_PASSWORD` for the example. Pass a URL as an argument to `examples.run` to override localhost. Local publication installs snapshot artifacts in your local Ivy repository; it does not publish a public release.

## Make a typed request

The default backend is `obs-websocket-client-sttp` (JDK `HttpClient`, no effect runtime). OkHttp, ZIO, fs2, and Pekko adapters publish as separate artifacts with the same session API; see [choosing a WebSocket backend](guides/backends.md).

An equivalent runnable example lives in `examples/src/com/worxbend/obs/websocket/client/examples/Quickstart.scala`; the snippet below is compiled by the documentation build (`tools/doc_snippets.py`).

```scala
import com.worxbend.obs.websocket.client.*
import com.worxbend.obs.websocket.client.protocol.requests.*
import com.worxbend.obs.websocket.client.transport.sttp.SttpObsClient

val config = ObsConfig(
  passwordProvider = PasswordProvider.fixedNonBlank(sys.env.get("OBS_WS_PASSWORD"))
)
val result = SttpObsClient.connect(config): session =>
  session.request(GetSceneList())
```

The connection callback owns the session. Returning from it closes the socket and joins its workers. Connection errors are the outer `Either`; each operation has its own `Either`. Call `.flatten` when your callback returns one operation's result. An exception thrown from the callback is a defect: it propagates raw after cleanup and is never wrapped in an `ObsError`, while expected failures stay inside the returned `Either`.

## Consume events

```scala
session.withEvents(Set("CurrentProgramSceneChanged")): subscription =>
  subscription.flow.take(1).runForeach(println)
```

This waits for a future matching event. Arrange a deadline in your application when waiting is optional. Subscriptions broadcast independently and have bounded buffers. The default overflow policy fails that subscription; see [Events and ownership](events.md).

A runnable event-driven companion lives in [StudioMonitor.scala](../examples/src/com/worxbend/obs/websocket/client/examples/StudioMonitor.scala): it blocks on a subscription, reacts to stream and record state events, and snapshots stream health only when an event makes it meaningful. Run it with `./mill --no-server examples.runMain com.worxbend.obs.websocket.client.examples.StudioMonitor`. Typed selectors are covered under [typed subscriptions](events.md#typed-subscriptions); high-volume feeds such as `InputVolumeMeters` additionally require their explicit server event-subscription intent in `ObsConfig.eventSubscriptions`.
