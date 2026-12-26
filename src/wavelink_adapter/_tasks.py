"""Cancellation handling shared by the adapter and transport shutdown paths."""

from __future__ import annotations

import asyncio


async def finish_task(
    task: asyncio.Task[None], *, allow_cancelled: bool = False
) -> None:
    """Wait for cleanup, then propagate a cancellation of the caller."""
    cancelled = None
    while not task.done():
        try:
            # Cancelling wait() leaves the child running, even on repeated stops.
            await asyncio.wait([task])
        except asyncio.CancelledError as exc:
            cancelled = exc
    if not (allow_cancelled and task.cancelled()):
        task.result()
    if cancelled is not None:
        raise cancelled
