# Migrating from WaveLinkClient 0.1.1 to WaveLinkAdapter

[Russian](MIGRATION.ru.md) · [User guide](../README.md)

The distribution is still `wavelink-adapter` and the Python package is still
`wavelink_adapter`. **This is a breaking change for 0.1.1 callers.**
`WaveLinkAdapter` manages the connection. Its `WaveLinkAPI` object handles
commands, events and state. Wait for the session to be ready before sending
the first command.

## Public API changes

The package root retains 48 of the 50 names exported in 0.1.1. It removes
`WaveLinkClient` and `ConnectionState` and adds 19 names.

| Purpose | New exports from `wavelink_adapter` |
|---|---|
| Connection and operations | `WaveLinkAdapter`, `WaveLinkAPI` |
| Session and state | `SessionStatus`, `RestorationResult`, `StateSnapshot` |
| RPC | `AddToChannelParams`, `SetPluginInfoParams`, `CommandResult`, `MethodResult`, `WaveLinkSendError` |
| Wave Cast and window layout | `RemoteMixer`, `WindowMode`, `WindowModeSettings` |
| Soundboard | `Sound`, `SoundCategory`, `SoundImage`, `TriggerSoundParams`, `TriggerRandomSoundParams`, `TriggerRandomSoundResult` |

Of the 46 public methods on `WaveLinkClient`, 32 have the same signature on
`WaveLinkAPI`. Changes affect `set_input_device`, `call`, the type annotations
on `on_typed` and `off_typed`, and the four `stream_*` methods. Sections 1, 2
and 4 list replacements for the six removed methods.

To try this revision, activate a fresh Python 3.11+ virtual environment and
install the checkout from the repository root.

```bash
python -m pip install -e .
```

## 1. Update imports and startup

Replace `async with WaveLinkClient() as client` with the following pattern.
With Wave Link running, this script prints the available channels.

```python
import asyncio

from wavelink_adapter import WaveLinkAdapter


async def main() -> None:
    async with WaveLinkAdapter() as api:
        await api.wait_until_ready(timeout=10)
        for channel in await api.get_channels():
            print(channel.id, channel.name)


asyncio.run(main())
```

Keep importing models, handler types and exceptions from `wavelink_adapter`.
Move imports from the former `wavelink_adapter.client` and
`wavelink_adapter.models` modules to the package root. If you used the
`next_adapter` prototype, change that prefix to `wavelink_adapter`.

| In 0.1.1 | In the new API |
|---|---|
| `client = WaveLinkClient()` | Create `adapter = WaveLinkAdapter()`. Pass `adapter.api` to components that only need `WaveLinkAPI` operations. |
| `await client.connect()` | Call `api = await adapter.start()`, then `await api.wait_until_ready(timeout=10)`. Both `start()` and context entry return as soon as the background tasks start. |
| `await client.wait_until_connected(timeout=10)` | `status = await api.wait_until_ready(timeout=10)` returns a `SessionStatus`. |
| `client.state is ConnectionState.CONNECTED` | Check `api.is_ready`. Inspect `api.session.phase` and `api.session.reason` for details. |
| `client.connected_port`, `client.ws` | During restoration and while ready, `api.session.address` holds the verified WebSocket URL. The socket itself is private. |
| `await client.close()` | If you started the adapter manually, call `await adapter.stop()` in a `finally` block. Create a new adapter to restart after stopping. |

You can register handlers on `adapter.api` before startup. Repeated calls to
`start()` while running and automatic reconnects preserve the same API object.

## 2. Review connection settings

All `WaveLinkAdapter` arguments are keyword-only. Durations are in seconds.
If you read configuration from client attributes, keep those values in your
application.

| In 0.1.1 | What to use now |
|---|---|
| `host`, `discover_ports()`, `FALLBACK_PORTS` | Discovery checks Windows and WSL for `ws-info.json`, then tries ports 1884–1893 on `127.0.0.1`. For a fixed endpoint, pass `addresses=lambda: ["ws://127.0.0.1:1884"]`. |
| `debug=True` | Configure the `wavelink_adapter` logger with Python's `logging` module. The adapter no longer logs individual WebSocket frames. |
| `event_queue_size` | `queue_size=256` sets the transport queue capacity. Each event stream has its own `queue_size`, also 256 by default. Omit an explicit `None` or supply a positive integer. |
| `open_timeout`, `close_timeout` | Both default to 3 seconds. The new `probe_timeout` and `send_timeout` each default to 10 seconds. Use finite positive values. |
| `rpc_timeout` | Defaults to 10 seconds. Pass `None` to disable the default RPC timeout. Set a separate timeout on `wait_until_ready()`. |
| `reconnect_backoff` | Remove this argument. The delay doubles after failed attempts, from `reconnect_initial_delay=0.5` up to `reconnect_max_delay=10.0`. |
| `auto_reconnect=True` | Retries now include failures at startup. Set this to `False` for one pass through the candidate addresses. |

To reuse port discovery with a different host, import `discover_addresses`
from `wavelink_adapter.wave_link` and pass
`addresses=lambda: discover_addresses(host)`. The adapter calls the function
on each connection attempt.

## 3. Update commands and RPC calls

Move reads and individual channel, mix, input and output controls to `api`.
Their method names and arguments are unchanged. Review batch input updates
and direct RPC calls separately.

| In 0.1.1 | In the new API |
|---|---|
| `await client.set_input_device(device_id, inputs)` | Use `await api.set_input_device(InputDeviceUpdate(device_id, inputs))`, where `inputs` is a list of `InputUpdate` objects. |
| `(await client.call("getChannels"))["channels"]` | Both `await api.get_channels()` and `await api.call("getChannels")` return a list of `Channel` objects. Read `channel.id` instead of `channel["id"]`. |
| `await client.call("setChannel", {"id": cid, "isMuted": True})` | Use `await api.set_channel_mute(cid, True)` or `await api.call("setChannel", ChannelUpdate(cid, is_muted=True))`. Both return a `ChannelUpdate`. |

For registered methods, `call()` uses the same validation as the named
operations. Omit `params` or pass `None` for reads. Supply a model for writes,
such as `SetPluginInfoParams` for `setPluginInfo` or `AddToChannelParams` for
`addToChannel`. Convert incoming JSON objects with the appropriate model's
`from_dict()`, for example `ChannelUpdate.from_dict(payload)`. To serialize a
result, call `to_dict()` on the model or on each model in a list.
Unregistered methods still accept and return plain JSON values.

- Use string IDs and boolean flags. `clamp01()` and level controls clamp
  finite `int` and `float` values to the range 0–1. They reject strings and
  booleans.
- If you supply both `id` and `mix_id` on `ChannelMix` or `ChannelMixUpdate`,
  they must agree. Read `identifier` to handle either spelling.
- For interface revision 3, the adapter converts legacy forms to `id` in
  `setChannel.mixes` and nested parameters in `setOutputDevice`. Specify
  `outputs` in `OutputDeviceUpdate` and `is_enabled` in effect updates. The
  initial probe determines the request format for the entire connection.
- Update test fixtures to use `app_id="EWL"` and a positive integer for
  `interface_revision`, either as a number or a string of decimal digits.
  `ApplicationInfo` now validates both fields.
- Read `Output.supports_mute`, `LevelValue.unit`, `LevelValue.step_size` and
  the channel fields on `FocusedAppChannel` as attributes. Reserve `extra`
  for unknown fields. Duplicating a known key there raises
  `WaveLinkSchemaError` during serialization.

## 4. Move subscriptions and cached state

| In 0.1.1 | In the new API |
|---|---|
| `await client.subscribe_realtime()` | `await api.subscribe_focused_app()` |
| `await client.try_subscribe_level_meters()` | To retain the same behavior, call `await api.subscribe_focused_app()`, then `await api.subscribe_all_level_meters()`. The second call covers local meters only. |
| `client.on(method, handler)` | Use `api.on(method, handler)`. The handler receives a `JsonValue`. Check for a dictionary before looking up keys. |
| `client.on_typed(...)`, `client.stream_events(...)` | Call the same methods on `api`. The event name determines the type. For example, `channelChanged` yields a `Channel` and `channelsChanged` yields a `list[Channel]`. |
| `WaveLinkClient.TYPED_EVENT_METHODS`, `WaveLinkClient.LEVEL_METER_TYPES` | Use the keys of `wavelink_adapter.protocol.NOTIFICATION_REGISTRY` for event names and `typing.get_args(LevelMeterType)` for meter types. |
| `client.channels`, `client.mixes` and other cached properties | Read the matching fields on `api.snapshot`, including `application_info`, `input_devices`, `output_devices`, `main_output`, `focused_app` and `level_meters`. |

Use `subscribe_level_meter()` for an individual meter. Pass the same
`sub_id` when disabling it. On revision 3, each mix can have an independent
subscription for the same channel. Closing a stream or calling `off()` or
`off_typed()` removes only the local listener. If subscribing to all meters
fails partway through, confirmed subscriptions remain active.

For `on_typed()` and `stream_events()`, type checkers infer the payload type
from a known event name. A variable of type `str` uses the full `WaveLinkEvent`
union. The four methods `stream_events()`, `stream_level_meters()`,
`stream_input_device_changes()` and `stream_focused_app_changes()` return
async generators. Use `contextlib.aclosing` when exiting a loop early.

Each access to `api.snapshot` returns a detached copy without a network
request. Reads and notifications update the cache. Use a command's return
value for immediate confirmation. A disconnect clears the cache and any
buffered events from that session.

## 5. Handle reconnects and errors

`api.stream_sessions()` yields the current status first, then transitions
between `disconnected`, `failed`, `restoring`, `ready` and `stopped`. On each
new connection, the adapter attempts to restore confirmed plugin metadata
and subscriptions. **A ready session can still have failed restoration
steps.** Check `status.failures` and fetch the collections you need again.

```python
from wavelink_adapter import WaveLinkAPI, WaveLinkDisconnectedError


async def watch_sessions(api: WaveLinkAPI) -> None:
    async for status in api.stream_sessions():
        if not status.is_ready or status != api.session:
            continue
        for failure in status.failures:
            print(failure.operation, failure.target_id, failure.error)
        try:
            channels = await api.get_channels()
        except WaveLinkDisconnectedError:
            continue
        if status == api.session:
            print(status.connection_id, len(channels))
```

- Calls before readiness or during reconnection immediately raise
  `WaveLinkDisconnectedError`. Use `wait_until_ready()` to wait explicitly.
  An expired readiness or RPC deadline raises `WaveLinkTimeoutError`.
- Encoding and send failures raise the new `WaveLinkSendError`. Invalid
  parameter schemas raise `WaveLinkSchemaError`. A malformed response raises
  `WaveLinkProtocolError`.
- `WaveLinkRpcError` still exposes `code`, `message`, `data`, `method`,
  `request_id` and `is_invalid_params`. Its constructor no longer accepts a
  string or dictionary. In tests, have the server return a JSON-RPC `error`.
- The adapter no longer retries a command with a different parameter shape
  after error `-32602`. A command may have taken effect if the response
  was lost or the caller cancelled after sending began. Check the current
  state before retrying.

## Verify the migration

Run `python -m unittest discover -v` from the repository root. The default
suite runs without Wave Link. With Wave Link 3.5 running, you can also check
reads and cache contents with
`python -m unittest -v tests.live.LiveTests.test_reads_and_cache`.

The [API overview](../README.md#api-overview) lists the new Wave Cast
(`get_remote_mixers`), Soundboard (`get_sounds`, `get_sound_categories`,
`trigger_sound`, `trigger_random_sound`) and window controls
(`get_window_mode`, `set_window_mode`).
