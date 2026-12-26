<div align="center">
  <p><strong>English</strong> · <a href="https://github.com/Nekit678/WaveLinkAdapter/blob/main/README.ru.md">Русский</a></p>
  <img src="https://raw.githubusercontent.com/Nekit678/WaveLinkAdapter/main/examples/web_mixer/web/favicon.svg" width="96" height="96" alt="WaveLinkAdapter logo">
  <h1>WaveLinkAdapter</h1>
  <p><strong>An asynchronous Python client for the local Elgato Wave Link 3.x WebSocket / JSON-RPC API</strong></p>
  <p>
    <a href="https://pypi.org/project/wavelink-adapter/"><img src="https://img.shields.io/pypi/v/wavelink-adapter?style=flat-square&amp;logo=pypi&amp;logoColor=white" alt="PyPI version"></a>
    <a href="https://www.python.org/downloads/"><img src="https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&amp;logo=python&amp;logoColor=white" alt="Python 3.11+"></a>
    <a href="https://www.elgato.com/us/en/s/wave-link-app"><img src="https://img.shields.io/badge/Wave%20Link-3.x-12A8E8?style=flat-square" alt="Wave Link 3.x"></a>
    <a href="https://github.com/Nekit678/WaveLinkAdapter/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/Nekit678/WaveLinkAdapter/ci.yml?branch=main&amp;style=flat-square&amp;label=CI&amp;logo=githubactions&amp;logoColor=white" alt="CI status"></a>
    <a href="https://github.com/Nekit678/WaveLinkAdapter/blob/main/LICENSE"><img src="https://img.shields.io/pypi/l/wavelink-adapter?style=flat-square" alt="MIT license"></a>
  </p>
  <p>
    Control Wave Link channels, mixes, devices, effects, and subscriptions<br>
    from Python, WSL, or the included tablet-friendly web console.
  </p>
  <p>
    <a href="#quick-start">Quick start</a> ·
    <a href="https://pypi.org/project/wavelink-adapter/">PyPI</a> ·
    <a href="#web-mixer">Web Mixer</a> ·
    <a href="#api-overview">API</a> ·
    <a href="#development">Development</a>
  </p>
</div>

---

## About

`WaveLinkAdapter` connects to a running Elgato Wave Link instance,
automatically discovers its local WebSocket port, and exposes a convenient
asynchronous API backed by typed data models. It can serve as the foundation
for:

- Stream Deck integrations;
- REST APIs and WebSocket gateways;
- desktop applications;
- home automation;
- custom audio control surfaces.

The repository also includes **Web Mixer**, a responsive touch-friendly
console that runs in a browser without Node.js or a separate build step.

> [!NOTE]
> WaveLinkAdapter is an unofficial community project and is not affiliated with
> or endorsed by Elgato. Elgato and Wave Link are trademarks of their respective
> owners.

> [!IMPORTANT]
> Version 0.2.0 replaces `WaveLinkClient` from 0.1.1 with `WaveLinkAdapter` and
> `WaveLinkAPI`. The
> [migration guide](https://github.com/Nekit678/WaveLinkAdapter/blob/main/docs/MIGRATION.md)
> covers breaking changes, including connection readiness and typed RPC calls.

## Table of contents

- [Features](#features)
- [How it works](#how-it-works)
- [Requirements](#requirements)
- [Installation](#installation)
- [Quick start](#quick-start)
- [Web Mixer](#web-mixer)
- [Common use cases](#common-use-cases)
- [Events and state](#events-and-state)
- [Client configuration](#client-configuration)
- [API overview](#api-overview)
- [Error handling](#error-handling)
- [Tests](#tests)
- [Project structure](#project-structure)
- [Architecture](https://github.com/Nekit678/WaveLinkAdapter/blob/main/docs/ARCHITECTURE.md)
- [Changelog](https://github.com/Nekit678/WaveLinkAdapter/blob/main/CHANGELOG.md)

## Features

| | Feature | What it provides |
|:--:|---|---|
| 🔎 | Automatic port discovery | Reads `ws-info.json` on Windows and WSL, then falls back to the Wave Link 3.x port range. |
| ⚡ | Asynchronous JSON-RPC | Concurrent requests, per-call timeouts, and correct response correlation. |
| 🔁 | Automatic reconnection | Exponential backoff with subscription and plugin metadata restoration. |
| 🎚️ | Mixer control | Channels, mixes, inputs, outputs, mute, levels, routing, and effects. |
| 🎛️ | Wave Link 3.5 | Wave Cast mixers, Soundboard and window layouts (interface revision 3). |
| 📡 | Event support | Raw and typed handlers, plus asynchronous event streams. |
| 🧩 | Typed models | `dataclass` schemas, input validation, and preservation of unknown API fields. |
| 📚 | IDE documentation | Detailed docstrings for every public class, method, model, result, and error. |
| 🛠️ | Low-level access | A universal `call()` method for RPC methods without a dedicated wrapper. |
| 📱 | Web interface | A ready-to-use local mixer for desktop and tablet browsers. |

## How it works

```mermaid
flowchart LR
    WL["Elgato Wave Link<br>Windows"] <-->|"WebSocket · JSON-RPC"| Core["WaveLinkAdapter<br>asyncio"]
    Core --> Types["wavelink_adapter.api<br>dataclass models"]
    Core --> App["Your application"]
    Core --> Gateway["WebSocket gateway"]
    Gateway --> Browser["Web Mixer<br>browser / tablet"]
```

Use one `WaveLinkAdapter` to manage the connection. The adapter exposes the
same `WaveLinkAPI` before startup and across reconnects. Share it between
tasks that read state, register handlers or send concurrent commands.

## Requirements

- Python `3.11+`;
- Elgato Wave Link `3.x` running on Windows;
- `websockets>=16,<17`;
- Windows or WSL for automatic discovery of the local Wave Link instance.

Python 3.11 is required because the client uses `asyncio.timeout()`.

## Installation

Install the library from PyPI in a Python 3.11+ virtual environment.

```bash
python -m pip install "wavelink-adapter==0.2.0"
```

For the Web Mixer example or development, clone the repository and install
the checkout in a separate environment.

```bash
git clone https://github.com/Nekit678/WaveLinkAdapter.git
cd WaveLinkAdapter
python -m venv .venv
```

<details>
<summary><strong>Windows PowerShell</strong></summary>

```powershell
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

</details>

<details>
<summary><strong>Linux / WSL</strong></summary>

```bash
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

</details>

Start Wave Link before connecting. When running inside WSL, the client
automatically searches mounted Windows drives for `ws-info.json`.

## Quick start

```python
import asyncio

from wavelink_adapter import WaveLinkAdapter


async def main() -> None:
    async with WaveLinkAdapter() as api:
        await api.wait_until_ready(timeout=10)
        info = await api.get_application_info()
        print(f"Wave Link {info.version}")

        for channel in await api.get_channels():
            print(channel.id, channel.name, channel.is_muted)


asyncio.run(main())
```

Entering the context starts background tasks and returns `WaveLinkAPI`.
Wait for `wait_until_ready()` before sending commands. Leaving the context
stops the adapter even if a command fails.

### Long-lived client

For manual startup, use `adapter.api` to install handlers before connecting.
Keep the adapter running while your application handles requests.

```python
import asyncio

from wavelink_adapter import WaveLinkAdapter


async def serve(shutdown: asyncio.Event) -> None:
    adapter = WaveLinkAdapter(rpc_timeout=5.0)
    adapter.api.on_typed("channelChanged", print)
    try:
        api = await adapter.start()
        await api.wait_until_ready(timeout=10)
        print(await api.get_channels())
        await shutdown.wait()
    finally:
        await adapter.stop()
```

Create a new adapter to start again after `stop()`.

## Web Mixer

The ready-to-run example lives in
[`examples/web_mixer`](https://github.com/Nekit678/WaveLinkAdapter/tree/main/examples/web_mixer).
It starts a Python gateway, serves the bundled web interface, and shares one
Wave Link connection across all connected browsers. The Web Mixer is available
in a source checkout and isn't installed by the core library wheel.

```bash
python -m examples.web_mixer.server
```

Once the server starts, open **<http://127.0.0.1:8765>**.

Web Mixer supports:

- per-mix channel levels and mute controls;
- input, output, and main-output management;
- software, VST, and hardware DSP effects;
- gain, gain lock, and Mic/PC balance;
- application routing between channels;
- live stereo level meters;
- automatic reconnection and meter subscription restoration.

### Tablet access

On a trusted local network, listen on all interfaces:

```bash
python -m examples.web_mixer.server --host 0.0.0.0
```

Then open `http://COMPUTER-IP:8765` on the tablet. Private addresses from
`10.0.0.0/8`, `172.16.0.0/12`, and `192.168.0.0/16` are allowed by default.

Additional server options:

```bash
python -m examples.web_mixer.server \
  --host 127.0.0.1 \
  --port 9000 \
  --allow-origin http://localhost:5173
```

| Option | Purpose |
|---|---|
| `--host` | Interface on which the gateway listens. |
| `--port` | Shared HTTP and WebSocket port; defaults to `8765`. |
| `--wavelink-host` | Host that exposes the Wave Link RPC endpoint. |
| `--allow-origin` | Allowed browser Origin; may be specified more than once. |
| `--no-web-ui` | Run the WebSocket gateway without serving the web client. |
| `--debug` | Enable verbose logging. |

> [!WARNING]
> `--allow-origin '*'` disables Origin validation. Do not expose the gateway to
> the public internet without separate authentication and a TLS proxy.

## Common use cases

### Reading mixer state

The following snippets run inside the ready session from the quick start.
Use identifiers returned by Wave Link for your current devices and mixer.

```python
inputs = await api.get_input_devices()
outputs = await api.get_output_devices()
channels = await api.get_channels()
mixes = await api.get_mixes()

for channel in channels:
    print("channel", channel.id, channel.name)

for mix in mixes:
    print("mix", mix.id, mix.name)
```

### Controlling channels and mixes

```python
await api.set_channel_level(channel_id, 0.5)
await api.set_channel_mute(channel_id, True)
await api.set_channel_mix_level(channel_id, mix_id, 0.75)
await api.set_channel_mix_mute(channel_id, mix_id, False)
await api.set_channel_effect_enabled(channel_id, effect_id, True)

await api.set_mix_level(mix_id, 0.9)
await api.set_mix_mute(mix_id, False)
```

### Controlling inputs and outputs

```python
await api.set_input_mute(device_id, input_id, True)
await api.set_input_gain(device_id, input_id, 0.65)
await api.set_input_gain_lock(device_id, input_id, True)
await api.set_input_mic_pc_mix(device_id, input_id, 0.5)
await api.set_input_effect_enabled(device_id, input_id, effect_id, True)

await api.set_output_level(output_device_id, output_id, 0.8)
await api.set_output_mute(output_device_id, output_id, False)
await api.set_output_mix(output_device_id, output_id, mix_id)
await api.set_main_output(output_device_id, output_id)
```

Levels use values from `0.0` to `1.0`. Convenience methods clamp values to that
range and reject `NaN`, infinity, and `bool` values.

### Typed models

Named operations return `dataclass` models from `wavelink_adapter`. Use
`snake_case` attributes to access their fields.

```python
for channel in await api.get_channels():
    print(channel.id, channel.name, channel.is_muted)
    for mix in channel.mixes or []:
        print(mix.identifier, mix.level)
```

Every schema supports conversion in both directions:

```python
from wavelink_adapter import ChannelUpdate


update = ChannelUpdate(id="channel-id", level=0.5, is_muted=False)
print(update.to_dict())
# {'id': 'channel-id', 'level': 0.5, 'isMuted': False}
```

Required fields, types, and nested structures are validated while parsing.
Unknown fields introduced by newer Wave Link versions are retained in `extra`,
so they survive a serialization round trip.

### Calling RPC methods by name

`call()` applies the same contracts as the named operations. For registered
methods, pass a parameter model or omit `params` for reads. Results are
models or lists of models. Unregistered methods take and return plain JSON.

```python
from wavelink_adapter import ChannelUpdate

channels = await api.call("getChannels", timeout=2.0)
result = await api.call("setChannel", ChannelUpdate(channel_id, is_muted=True))
```

For a JSON-RPC gateway, use `decode_params(method, params)` from
`wavelink_adapter.protocol` before calling `api.call()`. Pass its result to
`encode_result(method, result)` to restore the wire format, including the
wrapper around empty collections. Both functions preserve unregistered JSON.

## Events and state

A raw event handler receives the original notification parameters:

```python
from wavelink_adapter import JsonValue


def log_focused_app(params: JsonValue) -> None:
    print("Focused application:", params)


api.on("focusedAppChanged", log_focused_app)
await api.subscribe_focused_app()
```

Known events also support typed handlers:

```python
from wavelink_adapter import FocusedAppChanged


def on_focused_app(event: FocusedAppChanged) -> None:
    print(event.name)


api.on_typed("focusedAppChanged", on_focused_app)
await api.subscribe_focused_app()
```

Or consume level meter events as an asynchronous stream:

```python
await api.subscribe_level_meter("channel", channel_id)

async for meters in api.stream_level_meters(queue_size=64):
    for meter in meters.channels or []:
        print(meter.id, meter.level_left_percentage)
```

`stream_events()`, `stream_focused_app_changes()`, and
`stream_input_device_changes()` are also available. Remove registered handlers
with `off()` and `off_typed()`.

Closing a stream removes its local listener. To disable a server subscription,
use the same target with `enabled=False`. To subscribe to every local meter,
call `await api.subscribe_all_level_meters()`. Focused app notifications and
Wave Cast meters have separate subscriptions.

`api.snapshot` returns a detached copy of the current session's state without
sending a request. Getters and notifications populate the cache. Use a
setter's return value for the immediate result.

If the transport notification queue fills up, the adapter logs the event
name and drops the incoming notification so RPC replies can still get through.
The cache may then be stale. Refresh the affected collection with its getter,
for example `await api.get_channels()`, before reading `api.snapshot` again.
An overflowing event stream drops new events only for that consumer.
`stream_sessions()` drops the oldest queued transition to retain the latest one.

### Reconnection behavior

The adapter retries failed connections by default, including at startup. A
disconnect clears the cache. In-flight requests are never replayed. A call
before readiness raises `WaveLinkDisconnectedError`.
With `auto_reconnect=False`, a failed connection attempt ends the session.
Both `api.session.reason` and the error from `wait_until_ready()` retain
the cause.

Observe `api.stream_sessions()` for the current status and subsequent changes.
On each new ready session, refresh the collections you need. Check
`status.failures` for plugin metadata or server subscriptions that could
not be restored. Local handlers remain registered across reconnects.

## Client configuration

The default address provider reads `ws-info.json` and tries ports 1884–1893.
For a fixed endpoint, supply a function that returns candidate URLs. The
adapter calls it again on every connection attempt.
The provider runs in a worker thread. Keep it bounded because stopping the
adapter cannot interrupt a running synchronous function. An `OSError` or
`ValueError` from the provider produces a `failed` status with a reason.
With automatic reconnection enabled, the adapter then retries discovery.

```python
from wavelink_adapter import WaveLinkAdapter

adapter = WaveLinkAdapter(addresses=lambda: ["ws://127.0.0.1:1884"])
```

| Parameter | Default | Purpose |
|---|:---:|---|
| `addresses` | `discover_addresses` | Provide WebSocket addresses in order of preference. Each candidate is verified. |
| `rpc_timeout` | `10.0` | RPC timeout in seconds. `None` disables it. |
| `open_timeout`, `close_timeout` | `3.0` each | Time to open or close one connection. A stalled close aborts the socket at the deadline. |
| `probe_timeout`, `send_timeout` | `10.0` each | Time to verify the service or send a request. |
| `queue_size` | `256` | Capacity of each transport queue. Event streams have independent limits. |
| `auto_reconnect` | `True` | Retry after failed attempts and connection loss. |
| `reconnect_initial_delay` | `0.5` | Initial delay between attempts. |
| `reconnect_max_delay` | `10.0` | Maximum delay as the backoff doubles. |

All timeouts and delays are in seconds. For diagnostics, configure the
`wavelink_adapter` logger with Python's `logging` module.

## API overview

| Category | Methods |
|---|---|
| Adapter | `start`, `stop`, `api` |
| Session | `wait_until_ready`, `is_ready`, `session`, `stream_sessions`, `snapshot` |
| Reading | `get_application_info`, `get_input_devices`, `get_output_devices`, `get_channels`, `get_mixes`, `get_remote_mixers` |
| Soundboard | `get_sounds`, `get_sound_categories`, `trigger_sound`, `trigger_random_sound` |
| Window | `get_window_mode`, `set_window_mode` |
| Inputs | `set_input_device`, `set_input_mute`, `set_input_gain`, `set_input_gain_lock`, `set_input_mic_pc_mix`, `set_input_effect_enabled` |
| Outputs | `set_output_device`, `set_main_output`, `set_output_level`, `set_output_mute`, `set_output_mix`, `remove_output_from_mix` |
| Channels | `set_channel`, `set_channel_level`, `set_channel_mute`, `set_channel_mix_level`, `set_channel_mix_mute`, `set_channel_effect_enabled`, `add_to_channel` |
| Mixes | `set_mix`, `set_mix_level`, `set_mix_mute` |
| Events | `on`, `off`, `on_typed`, `off_typed`, `stream_events`, and specialized stream methods |
| Subscriptions | `set_subscription`, `subscribe_focused_app`, `subscribe_level_meter`, `subscribe_all_level_meters` |
| Integrations | `set_plugin_info`, `call` |

For batch input updates, pass `InputDeviceUpdate(device_id, inputs)` to
`api.set_input_device()`. Import request models and exceptions directly from
`wavelink_adapter` or `wavelink_adapter.api`.

## Error handling

```python
from wavelink_adapter import (
    WaveLinkDisconnectedError,
    WaveLinkProtocolError,
    WaveLinkRpcError,
    WaveLinkSchemaError,
    WaveLinkSendError,
    WaveLinkTimeoutError,
)


try:
    await api.set_channel_level(channel_id, 0.5)
except WaveLinkTimeoutError as exc:
    print("Wave Link did not respond:", exc)
except WaveLinkDisconnectedError as exc:
    print("Connection lost:", exc)
except WaveLinkRpcError as exc:
    print("RPC error:", exc.code, exc.message, exc.data)
except WaveLinkSchemaError as exc:
    print("Invalid parameters:", exc)
except WaveLinkSendError as exc:
    print("Send failed:", exc)
except WaveLinkProtocolError as exc:
    print("Unexpected response shape:", exc)
```

| Exception | Cause |
|---|---|
| `WaveLinkRpcError` | Wave Link returned a JSON-RPC `error`. |
| `WaveLinkProtocolError` | The response does not match the expected contract. |
| `WaveLinkDisconnectedError` | The session is unavailable or changed during the call. |
| `WaveLinkTimeoutError` | The RPC or readiness deadline expired. |
| `WaveLinkSendError` | The request could not be encoded or sent. |
| `WaveLinkSchemaError` | A model or RPC parameter violates its schema. |

## Tests

```bash
python -m unittest discover -v
```

The default suite runs without Wave Link. The tests exercise
19 methods and 16 notification types through a local test WebSocket server.

### Integration with Wave Link 3.5

Run the integration tests from the repository root with Wave Link
3.5 (interface revision 3) and an active level meter. The base suite checks
reads, cache contents, subscriptions and errors for missing sounds.

```bash
python -m unittest -v tests.live
WAVELINK_SOAK_SECONDS=600 python -m unittest -v tests.live.LiveTests.test_soak
```

Set the following environment variables before running the base suite to enable
additional checks. In PowerShell, use e.g. `$env:WAVELINK_RESTART = "1"`.

| Variable | Test setup and behavior |
|---|---|
| `WAVELINK_WRITES=1` | Configure a channel, mix, input, output and an app on a software channel. The test reapplies current settings including the window mode and reassigns the last app to its existing channel. |
| `WAVELINK_TEST_SOUND=Silence` | Put one short sound named `Silence` in its own empty category. The test plays it directly and by random selection within the category. |
| `WAVELINK_RESTART=1` | When prompted, quit Wave Link completely and reopen it within 120 seconds. The test checks cache reset, restored subscriptions, fresh events and new reads. |
| `WAVELINK_SOAK_SECONDS=600` | Keep mixer settings stable. The test subscribes to all local meters and checks the cache against four concurrent reads, pausing 0.2 seconds between batches. |
| `WAVELINK_EVENT_SECONDS=300` | Trigger all 16 events within the specified time. Missing types are listed and fail the test. |

For event coverage, change both the membership and settings of channels,
mixes, inputs and outputs. Connect or disconnect a Wave Cast mixer, edit
Soundboard categories and sounds, play a sound, switch window modes and
change the focused app. Request a Stream Deck profile export to the test
client reporting `SD`. Use a test setup where audio interruptions are safe.

On the Windows test machine running Wave Link `3.5.0.5259`, all 19 methods
responded and 14 notification types were observed. Testing
`remoteMixersChanged` requires a second PC configured for Wave Cast. Opening
compact windows left `getWindowMode` at `fullSized` and produced no
`windowModeChanged`. The local test server covers both notification types.

## Project structure

```text
WaveLinkAdapter/
├── pyproject.toml                # Build and package metadata
├── LICENSE                       # MIT license
├── src/
│   └── wavelink_adapter/
│       ├── __init__.py           # Public API
│       ├── composition.py        # WaveLinkAdapter lifecycle
│       ├── api/                  # WaveLinkAPI and public types
│       ├── runtime/              # Sessions, cache, events and subscriptions
│       ├── protocol/             # Typed models and RPC contracts
│       ├── messaging.py          # Request IDs, response matching and deadlines
│       ├── rpc_errors.py         # Shared RPC failures
│       ├── transport/            # WebSocket and JSON-RPC
│       ├── wave_link.py          # Discovery and service probe
│       └── py.typed              # PEP 561 typing marker
├── tests/                        # Offline suite and opt-in live.py
├── CHANGELOG.md                  # Release history
├── docs/                         # Architecture and migration guides
└── examples/
    └── web_mixer/
        ├── server.py             # HTTP / WebSocket gateway
        ├── test_server.py
        └── web/                  # Build-free HTML, CSS, and JavaScript
```

## Development

Before submitting changes, run:

```bash
python -m unittest discover -v
python -m compileall src tests examples
python -m build
python -m twine check dist/*
```

Release publishing is automated through GitHub Actions and PyPI Trusted
Publishing. See the [release guide](https://github.com/Nekit678/WaveLinkAdapter/blob/main/RELEASING.md)
for the one-time setup and versioning procedure.

Issues and pull requests are welcome. When changing the RPC contract, include a
test that captures the new request or response shape and mention the Wave Link
version used for verification.

---

<div align="center">
  Built for local integrations with Elgato Wave Link.
</div>
