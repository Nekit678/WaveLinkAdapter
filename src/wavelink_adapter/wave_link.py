"""Address source and service probe supplied to Transport at assembly time."""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Iterator
from pathlib import Path

from .protocol.contracts import GET_APPLICATION_INFO, validate_application
from .transport import Probe

_logger = logging.getLogger(__name__)


def _ws_info_paths() -> Iterator[Path]:
    roots: list[Path] = []
    if local := os.environ.get("LOCALAPPDATA"):
        roots.append(Path(local))
    try:
        roots.extend(Path("/mnt").glob("[a-z]/Users/*/AppData/Local"))
    except OSError as exc:
        _logger.debug("Cannot enumerate mounted Windows profiles: %s", exc)

    for root in dict.fromkeys(roots):
        packages = root / "Packages"
        primary = packages / "Elgato.WaveLink_g54w8ztgkx496"
        yield primary / "LocalState" / "ws-info.json"
        try:
            for package in sorted(packages.glob("Elgato.WaveLink*")):
                if package != primary:
                    yield package / "LocalState" / "ws-info.json"
        except OSError as exc:
            _logger.debug("Cannot enumerate Wave Link packages: %s", exc)


def discover_addresses(host: str = "127.0.0.1") -> list[str]:
    """Prefer ports from Windows or WSL, then try the Wave Link 3.x range."""
    ports: list[int] = []
    for path in _ws_info_paths():
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            value = data["port"]
            if isinstance(value, str) and value.isdecimal():
                value = int(value)
            if type(value) is not int or not 1 <= value <= 65535:
                raise ValueError("Invalid port")
            ports.append(value)
        except (OSError, KeyError, TypeError, ValueError, RecursionError) as exc:
            _logger.debug("Ignoring invalid Wave Link port file %s: %s", path, exc)
    ports.extend(range(1884, 1894))
    return [f"ws://{host}:{port}" for port in dict.fromkeys(ports)]


WAVE_LINK_PROBE = Probe(
    GET_APPLICATION_INFO,
    validate_application,
    origin="streamdeck://",
    # getSounds includes all base64 artwork in a single message.
    max_size=8 * 1024 * 1024,
)
