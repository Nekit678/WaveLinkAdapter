# WaveLinkAdapter 0.2.0 architecture

[Русский](ARCHITECTURE.ru.md) · [API guide](../README.md) · [Migration from 0.1.1](MIGRATION.md)

One [`WaveLinkAdapter`](../src/wavelink_adapter/composition.py) owns the
background tasks for one client on an asyncio event loop. Application tasks
share the same `adapter.api` across connections. Each verified connection has
its own local `connection_id`, cache and restoration report.

## Layer boundaries

The adapter constructs the layers from Transport up to API. Each port
exposes the operations needed by the next layer. The adapter retains
control of startup and shutdown.

| Layer | Port it uses | Responsibility |
|---|---|---|
| [API](../src/wavelink_adapter/api/) | `RuntimePort` | Named operations, dynamic calls, event listeners, state access and public errors. |
| [Runtime](../src/wavelink_adapter/runtime/layer.py) | `ProtocolPort` | Session readiness, subscription recovery, cached state and event delivery. |
| [Protocol](../src/wavelink_adapter/protocol/layer.py) | `MessagingPort` | Stateless conversion and validation of Wave Link parameters, results and notifications. |
| [Messaging](../src/wavelink_adapter/messaging.py) | `TransportPorts` | Request IDs, deadlines, matching replies to calls and forwarding connection events. |
| [Transport](../src/wavelink_adapter/transport/connection.py) | WebSocket | Connection attempts, service verification, JSON-RPC envelopes, socket I/O and retries. |

[Service configuration](../src/wavelink_adapter/wave_link.py) supplies the
address provider, probe, WebSocket origin and 8 MiB message limit. The
[Web Mixer gateway](../examples/web_mixer/server.py) calls
[`decode_params()` and `encode_result()`](../src/wavelink_adapter/protocol/contracts.py)
before and after `api.call()`. This keeps wire formats, including empty
collection wrappers, in Protocol.

## Connection and session lifetime

1. Construction performs no I/O. `start()` starts Messaging, Runtime and
   Transport in that order. Both `start()` and `async with` return the API
   immediately. Run `await api.wait_until_ready(timeout=10)` before issuing commands.
2. The initial status is `disconnected`. Transport obtains candidate URLs
   on every attempt. It sends `getApplicationInfo` with ID 0 and checks
   for `appID="EWL"` and a positive interface revision. The verified revision
   determines request formatting until disconnect. Exhausting the candidates
   produces a `failed` status.
   With `auto_reconnect=False`, the session then becomes `stopped`. Both
   `api.session.reason` and the `WaveLinkDisconnectedError` raised by
   `wait_until_ready()` retain the reason for the failure.
3. On `Connected`, Runtime publishes `restoring`. It restores confirmed plugin
   metadata, the focused app subscription and then level meters in registration
   order. It [rebuilds meter keys](../src/wavelink_adapter/runtime/subscriptions.py)
   for the new revision. When keys merge, the first registration sets the
   position and the latest confirmed request supplies the parameters.
4. `ready` allows calls. Check `status.failures` for individual restoration
   errors. A disconnect interrupts restoration, clears the cache and discards
   buffered events from the old session. Local listeners survive reconnects.
   Use `api.stream_sessions()` to refresh needed collections on each new
   ready connection. Transport retries with exponential backoff by default.
5. The last context to exit calls `stop()`. An explicit stop affects all
   users immediately. The adapter blocks new sends and retries, then stops
   Runtime, Messaging and Transport. Shutdown defers caller cancellation until
   cleanup finishes. A stalled WebSocket close triggers an abort after
   `close_timeout`. This timeout covers the socket only. Handlers must cooperate
   with cancellation, and synchronous address providers must bound their own
   work. Once `stopped`, use a new adapter.

## Requests, ordering and backpressure

For `await api.get_channels()`, Runtime checks readiness and binds the call
to the current connection. Protocol selects the `getChannels` contract.
Messaging tracks the request by `(connection_id, request_id)`. Only the
request ID goes on the wire, starting at 1 on each connection. Protocol
decodes `result.channels` into `list[Channel]` before Runtime updates the cache.

Messaging starts the `rpc_timeout` deadline before waiting for queue space.
It covers the wait for the reply, including during restoration. A value of
`None` disables the default RPC deadline. Transport still limits the time
to send each request with `send_timeout`.

Transport owns [four bounded queues](../src/wavelink_adapter/transport/ports.py).
`queue_size` applies to each queue separately and defaults to 256.

| Queue | Messaging access | When full |
|---|---|---|
| `outgoing` | Write requests | Wait in submission order within the RPC deadline. |
| `incoming` | Read replies and request failures | Wait for space so replies survive a busy consumer. |
| `notifications` | Read unsolicited events | Log the event name and drop the new notification so replies can proceed. |
| `session_events` | Read connection transitions | Wait for space and preserve transition order. |

Replies and disconnects travel separately. `Disconnected.incoming_count`
lets Messaging account for replies already accepted on that connection
before failing unanswered calls. Queued calls cancelled or expired before
send are skipped. Once sending starts, the server may execute the command
even if the caller times out or cancels. Check the current state before
retrying. The adapter never replays in-flight commands.

## Cache and notifications

[Runtime state](../src/wavelink_adapter/runtime/state.py) uses read order and
local receive timestamps to keep late replies from overwriting newer data.
It can reapply newer partial updates over a full read. `api.snapshot` returns
a detached copy. For immediate confirmation of a write, use its return value.
If Transport drops a notification, refresh the affected collection with its
getter. For a missed `channelChanged`, call `await api.get_channels()`.

[Event handlers](../src/wavelink_adapter/runtime/events.py) run sequentially
after cache processing, typed handlers first, then raw handlers. Each gets
its own copy. Unknown events and invalid typed payloads reach raw handlers
only. Slow handlers delay subsequent events while separate tasks process
replies and connection changes. Each event stream drops new items on overflow.
A session stream evicts its oldest queued status. Closing an event stream
removes its local listener. Disable the server subscription separately.

## Failures at the API boundary

[Shared RPC errors](../src/wavelink_adapter/rpc_errors.py) keep request context.
The [public API](../src/wavelink_adapter/api/errors.py) translates them and
protocol validation failures without retrying the request.

| Failure | Public exception |
|---|---|
| Invalid model or registered RPC parameters | `WaveLinkSchemaError` |
| Malformed reply with a matching ID or invalid result | `WaveLinkProtocolError` |
| JSON-RPC rejection | `WaveLinkRpcError` |
| Encoding or sending failed | `WaveLinkSendError` |
| RPC or readiness deadline expired | `WaveLinkTimeoutError` |
| Session unavailable or changed | `WaveLinkDisconnectedError` |

Caller cancellation propagates as `asyncio.CancelledError`. The
[composition tests](../tests/test_composition.py) cover shutdown and recovery.
The [loopback integration tests](../tests/test_integration.py) exercise the
registered RPCs and notifications without a running Wave Link instance.
