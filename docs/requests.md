# Requests and failures

Generated request classes live in `com.worxbend.obs.websocket.client.protocol.requests`. A `Request[A]` determines its response type. The session discovers available request names using `GetVersion` immediately after identification. Typed requests absent from the discovered capability set are rejected locally with `ObsError.UnsupportedRequest` — an empty capability set rejects every typed request. `RawRequest` entries bypass this check and reach the server.

For a complete read-only workflow with a runnable companion, see [Connect to OBS and read version and scenes](guides/read-version-and-scenes.md).

## Optional and nullable fields

Generated optional request fields use `Field.Missing`, `Field.Null`, or `Field.Value(value)`. Missing values are omitted. Explicit null remains distinct on the wire. Required nullable response fields use `Option`. The generator keeps documented numbers as exact `BigDecimal`; it does not guess that every number is an integer.

Whether a field takes a plain value or `Field.Value` is schema-driven, not per-request: upstream marks the field optional or not. `CreateScene(sceneName = ...)` takes a plain `String` because the field is required, while `SetCurrentProgramScene(sceneName = Field.Value(...))` wraps it because upstream marks `sceneName` optional there (either name or UUID may identify the scene). The same name can therefore appear with different shapes across requests. A plain value is also accepted for an optional field and means `Field.Value`, courtesy of the `Field` companion conversion, so `SetCurrentProgramScene(sceneName = "Studio")` compiles; `Missing` and `Null` stay explicit. The plain-value form needs `import scala.language.implicitConversions` (or `-language:implicitConversions`) to compile without a feature warning; `Field.Value("Studio")` is the warning-free spelling.

The upstream catalog describes some nested values only as Object or Array<Object>. Generated fields remain `JsonObject` or `Vector[JsonObject]`. Read a property through validated accessors, or import `protocol.models.TypedPayloads.*` for typed views of scenes, inputs, scene items/transforms, monitors, filters, outputs/flags, transitions, property items, canvases, and volume meters. Views validate known fields and retain the original object through `raw`/`toJson`, including unknown keys. Optional version-added fields distinguish `Field.Missing`, `Field.Null`, and `Field.Value`.

## Category APIs and typed views

All 147 catalog requests also have generated category methods. Categories include `general`, `scenes`, `sceneItems`, `inputs`, `sources`, `filters`, `outputs`, `record`, `stream`, `transitions`, `mediaInputs`, `configuration`, `canvases`, and `ui`. They delegate to the same session request method.

```scala
import com.worxbend.obs.websocket.client.protocol.models.TypedPayloads.*

val result = session.scenes.getSceneList().map(_.typedScenes)
```

The outer `Either` describes the request outcome; the inner `Either` describes the nested model projection. This lets a caller distinguish connection failures from an incompatible nested payload shape.

## Expected errors

`ObsError` distinguishes configuration, authentication, protocol negotiation, malformed payload, local invalid requests, unexpected messages, oversized messages, unsupported incoming frames, OBS request rejection, timeout, bounded-capacity overflow, unsupported request, transport closure, ambiguous batch outcome, internal invariant violations, and closed session failures.

| Case | Meaning | Retry classification |
| --- | --- | --- |
| `InvalidConfiguration` | Invalid URI, nonpositive deadline or budget, or invalid reconnect policy; nothing was attempted | Terminal: deterministic |
| `Transport` | Socket or connection failure, optionally carrying the peer's close code | Retryable without a close code or with a transient code (1001, 1006, 1011, 1012, 1013); terminal on normal closure (1000) and OBS application codes (4009, 4010, 4011) |
| `Authentication` | Challenge failure, or OBS close 4009/4011 during identification | Terminal |
| `IncompatibleProtocol` | Negotiated RPC version is unsupported (OBS close 4010) | Terminal |
| `MalformedPayload` | An incoming message failed structural decoding | Terminal |
| `UnexpectedMessage` | A message arrived in an incompatible connection state | Terminal |
| `InvalidRequest` | Local catalog validation rejected the request before anything was sent | Terminal: deterministic |
| `MessageTooLarge` | A message exceeded the configured byte limit; outbound fails only that operation, inbound fails the session | Terminal: deterministic |
| `UnsupportedMessage` | An incoming frame the client can never use, such as binary in JSON mode; session-fatal | Terminal: deterministic |
| `InternalError` | A violated library invariant — a bug or broken injected dependency | Terminal: deterministic |
| `RequestRejected` | OBS rejected the request; carries type, request ID, status code, and optional comment | Terminal |
| `Timeout` | A configured deadline expired | Retryable |
| `Overflow` | A bounded budget — pending requests, outgoing queue, subscriber buffer — saturated | Terminal |
| `UnsupportedRequest` | The typed request is absent from the discovered capability set | Terminal |
| `AmbiguousBatchOutcome` | A batch's server-side outcome is uncertain after submission; wraps the cause | Terminal |
| `Closed` | The session or subscription is already closed | Terminal |

The protocol module reports structural decode failures as `ProtocolError(path, message)`. It is part of the public `Request` trait so custom request types can compose the generated decoders; payload contents and credentials are never included. The session maps local catalog validation failures to `ObsError.InvalidRequest` and incoming decode failures to `ObsError.MalformedPayload`, so session operations return `ObsError` while independent model/helper validation retains `ProtocolError`.

An OBS rejection preserves request type, request ID, status code, and optional comment. Do not log complete request/settings objects. Configuration rendering redacts the password provider and shows the URI: validation forbids credentials, query, and fragment components, so a valid URI never carries secrets, and unvalidated copies still have those components stripped defensively. Transport diagnostics omit peer-controlled exception text.

Connection URIs must use `ws` or `wss` with a host, and must omit userinfo, query parameters, and fragments. Use the password provider for OBS authentication and validated handshake headers for an intermediary's header-based authentication. A configured password over plaintext `ws` to a non-loopback host surfaces a `SessionDiagnostic.PlaintextCredentials` warning (see [scoped events](events.md#optional-sampling-and-diagnostics)); prefer `wss` off-loopback.

A `MessageTooLarge` failure on an outgoing request or batch is a deterministic local rejection: nothing was written to the socket, only the offending operation fails, the session stays alive, and a rejected batch is never reported as an ambiguous outcome. `UnsupportedMessage` (for example a binary frame in JSON mode) and an inbound `MessageTooLarge` fail the session. `InternalError` reports a violated library invariant — a bug or a broken injected dependency — never a user configuration problem. A defect inside the client's own reader or writer worker also fails the session with a non-retryable `InternalError` naming the cause's class, not a retryable `Transport` failure.

During identification, the OBS close codes 4009, 4010, and 4011 map to `Authentication`, `IncompatibleProtocol`, and `Authentication` (session invalidated) respectively. Once the session is ready, the same codes keep their transport classification, and every one of them remains non-retryable.

Retry classification for the opt-in reconnect entrypoint: transport failures without a close code, transient close codes (1001, 1006, 1011, 1012, 1013), and timeouts may retry. Deterministic conditions — `MessageTooLarge`, `UnsupportedMessage`, `InvalidConfiguration`, `InvalidRequest`, `InternalError`, malformed payloads, authentication and protocol failures, request rejections, and the terminal OBS close codes (1000, 4009, 4010, 4011) — recur identically after reconnect and never retry.

## Deadlines and backpressure

Connection, identification, request, and shutdown deadlines are configured separately: the `ObsConfig` fields `connectionTimeout`, `handshakeTimeout`, and `requestTimeout` each default to `10.seconds`, and `shutdownTimeout` defaults to `3.seconds`. Pending requests, the outgoing queue, message size, and each subscriber buffer are bounded. Saturation returns a typed overflow error. Concurrent responses correlate by request ID, independent of arrival order. Late or duplicate responses cannot revive completed requests. Injected request IDs are seeds: a shared connection-local ordinal makes wire IDs unique for the entire connection, including startup discovery, without retaining an unbounded history. Outgoing admission also checks the exact queued message owner.

`RequestOptions` overrides the session default for a complete exchange, including actor registration and response waiting. It applies to `request`, `rawRequest`, `batch`, and `typedBatch`. Use `withOptions` to apply it through category methods:

```scala
import com.worxbend.obs.websocket.client.RequestOptions
import scala.concurrent.duration.*

val result = session.withOptions(RequestOptions(timeout = Some(2.seconds))).general.getVersion()
```

One monotonic budget bounds registration and response waiting together; an actor invocation that starts after expiry cannot admit the request. Local validation snapshots each extensible type/payload getter once before actor admission, and sends exactly the validated snapshot. Typed decoding and required cancellation cleanup are additional work, so this is not a hard end-to-end wall-clock return guarantee. Interruption always queues owner-checked cleanup, even when a registration acknowledgement was interrupted; known late admissions are counted as canceled in diagnostics. Injected clocks must be monotonic, side-effect-free and prompt.

Each backend adapter separately enforces its options' write deadline for data and Pong writes (for example `SttpOptions.writeTimeout`); `ObsConfig.shutdownTimeout` bounds the Close attempt. A write timeout aborts that connection; it never replays the operation. Caller-owned backends must provide an abort hook that promptly unblocks both reads and writes. See [choosing a WebSocket backend](guides/backends.md) for the available adapters.

`SttpOptions.readIdleTimeout` (default `None`) is an opt-in completed-message deadline, not a heartbeat or frame-inactivity detector. A receive that does not assemble a complete JSON text message before expiry fails with retryable `ObsError.Timeout` and destroys the connection. Ping/Pong control frames do not reset it, and some backends consume those frames internally. A healthy quiet connection can therefore fail this policy. Enable it only when the application can require a bounded JSON message gap; leave it unset for event-driven observation of unchanged state. Backend-supported heartbeat health is a separate policy.

For an owned connection on the default backend, `SttpObsClient.connect(config, options, clientOptions)` accepts `SttpOptions` and `JdkClientOptions`. The okhttp adapter accepts the same transport options under the `transport.okhttp.OkHttpOptions` alias plus `OkHttpClientOptions`, and the JDK-backed zio and fs2 adapters accept `JdkClientOptions` as well; pekko's entrypoint takes `PekkoOptions` only. `OkHttpClientOptions.readTimeout` does not reach the WebSocket connection: sttp's OkHttp backend applies the upgrade request's read timeout (`ObsConfig.connectionTimeout`) over it. Construct custom handshake headers with `HandshakeHeaders.create`; reserved WebSocket/HTTP framing headers and invalid values are rejected, and rendering is redacted. `JdkClientOptions` accepts optional `ProxySelector` and `SSLContext` values. `withBackend` takes transport options but leaves TLS/proxy ownership with its supplied backend. Reconnect uses the same transport settings on each fresh generation.

## Inspect a response once

`requestEnvelope` retains the raw response data and its typed decode result from the same exchange. Server rejections and transport failures remain outer errors. A successful server response with an incompatible typed shape returns an envelope whose `decoded` member is `Left`; `raw` remains available. This is especially useful for operations that must not be issued again just to inspect their result.

```scala
import com.worxbend.obs.websocket.client.protocol.requests.GetVersion

val result = session.requestEnvelope(GetVersion()).map(envelope => (envelope.raw, envelope.decoded))
```

## Explicit readiness recovery

`requestWhenReady` retries only an explicit OBS NotReady rejection (207), only for names in `ReadinessPolicy.supportedRequests`. Raw requests, batches, and mutations are excluded. The read whitelist and every retry use one immutable type/payload snapshot, so an extensible getter cannot change a whitelisted read into a mutation between attempts. `maxAttempts` includes the first attempt, and the entire operation shares the configured request budget, including delays. `ObsConfig.readiness = Some(policy)` enables the same bounded recovery for startup capability discovery. Both behaviors are opt-in; authentication failures, timeouts, and uncertain writes are never readiness retries.

## Raw extensions

`session.rawRequest("VendorOperation", data)` and `RawRequest("VendorOperation", data)` are the escape hatches for vendor extensions and requests added by peers newer than the pinned catalog. Both bypass the capability check and reach the server, which decides whether to execute them. A `RawRequest` naming a catalog request still validates its fields against the catalog shape. Both forms keep the same correlation, timeout, size, and connection ownership rules. Unknown event types are delivered as `UnknownEvent`; see [Events and ownership](events.md).

## Startup discovery

`session.discovery` retains the immutable raw `GetVersion` response used to discover this generation's capabilities. Live application callbacks receive `Some`; the internal provisional session has no discovery yet. Use its validated JSON accessors or the catalog decoder when those facts are needed, rather than sending another version read. Discovery is not a cache of mutable OBS state and is not shared across reconnect generations.

## Batches

`session.typedBatch((BatchCall(GetVersion()), BatchCall(GetSceneList())))` retains each response type in its result tuple. `session.batch` exposes raw individual results. Choose serial realtime or serial frame execution and an explicit halt/continue policy. Nonempty parallel batches are rejected locally: supported OBS implementations cannot reliably associate their results with submitted requests. Typed batch entries are capability-checked like single typed requests; `RawRequest` entries bypass that check.

`BatchCodec` remains public typeclass evidence for `typedBatch`; its unchecked tuple-projection method is now package-private. This intentionally narrows the pre-stable API rather than exposing an operation that can throw for mismatched result vectors. Use `batch` or `typedBatch` for validated count/identity/halt sequencing. No stable source/binary compatibility baseline is promised yet.

A batch has no rollback and is not a transaction. A timeout or disconnect after submission is ambiguous. A batch rejected locally before anything reached the socket — invalid fields or an oversized payload — is not ambiguous and returns that precise error. Outstanding operations are never replayed automatically. Treat not-executed results separately from rejected requests.
