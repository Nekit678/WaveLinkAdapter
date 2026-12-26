# Changelog

## [0.2.0] - 2026-12-26

**Breaking release for users of 0.1.1.** See the migration guide in
[English](docs/MIGRATION.md) or [Russian](docs/MIGRATION.ru.md).

### Changed

- Replace `WaveLinkClient` and `ConnectionState` with `WaveLinkAdapter`,
  `WaveLinkAPI` and `SessionStatus`. Entering the async context starts the
  adapter. Await `api.wait_until_ready()` before issuing commands.
- Read cached models from `api.snapshot`. A disconnect clears the cache.
  Use `api.stream_sessions()` to refresh data and inspect restoration failures.
- Pass an `InputDeviceUpdate` to `set_input_device()`. For registered methods,
  `call()` now uses typed parameters and results. Unknown methods still use JSON.
- Select the wire format from the connected server's interface revision.
  Commands are no longer retried with different parameters after error `-32602`.
- Use the same typed contracts in the library and Web Mixer. The gateway
  limits individual requests across batches and waits for cleanup on shutdown.

### Added

- Support Wave Link 3.5 interface revision 3, including Wave Cast mixers,
  Soundboard, window layout and per-mix channel meters. The typed API covers
  19 RPC methods and 16 notifications.
- Restore confirmed plugin metadata and subscriptions on reconnect. Report
  individual failures in `SessionStatus.failures`.
- Add `WaveLinkSendError` and retain the last connection failure when
  automatic reconnection is disabled.
- Document the [architecture](docs/ARCHITECTURE.md) and
  [architecture in Russian](docs/ARCHITECTURE.ru.md).

### Fixed

- Preserve queued request order under load and skip cancelled or expired
  requests before sending. Bound WebSocket shutdown during a blocked write.
- Keep delayed replies from overwriting newer cached state. Rebuild meter
  keys after an interface revision change so disabled meters stay disabled.
- Report malformed responses with a usable request ID as protocol errors.
  Preserve caller cancellation when notification reads race with shutdown.

## [0.1.1] - 2026-07-18

- Add public API docstrings for IDEs and update the installation guide.

## [0.1.0] - 2026-07-18

- First PyPI release of the asynchronous Wave Link client.

[0.2.0]: https://github.com/Nekit678/WaveLinkAdapter/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/Nekit678/WaveLinkAdapter/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/Nekit678/WaveLinkAdapter/releases/tag/v0.1.0
