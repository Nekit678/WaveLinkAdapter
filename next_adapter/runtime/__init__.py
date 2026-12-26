"""Application sessions over a Protocol port.

Start Messaging first. Pass only runtime.port to the application, for example::

    runtime = Runtime(protocol.port)
    runtime.start()
    try:
        port = runtime.port
        port.on_typed("channelChanged", print)
        await port.wait_until_ready(timeout=5)
        channels = await port.call("getChannels")
        snapshot = port.state
    finally:
        await runtime.stop()

Calls require a ready session. Restoration and in-flight calls are bound to
one connection. The owner stops Messaging and Transport separately.
"""

from .events import EventHandler, TypedEventHandler
from .layer import Runtime, RuntimePort, RuntimeStopped
from .state import StateSnapshot

__all__ = [
    "EventHandler",
    "Runtime",
    "RuntimePort",
    "RuntimeStopped",
    "StateSnapshot",
    "TypedEventHandler",
]
