"""Development version of the adapter, separate from the published client.

Run one client from the repository root with Wave Link open::

    import asyncio
    from next_adapter import WaveLinkAdapter

    async def main() -> None:
        async with WaveLinkAdapter() as api:
            await api.wait_until_ready(timeout=10)
            print(await api.get_channels())

    asyncio.run(main())

For manual lifecycle control, register handlers on ``adapter.api`` before
``await adapter.start()`` and call ``await adapter.stop()`` in a finally block.
"""

from .api import WaveLinkAPI
from .composition import WaveLinkAdapter

__all__ = ["WaveLinkAPI", "WaveLinkAdapter"]
