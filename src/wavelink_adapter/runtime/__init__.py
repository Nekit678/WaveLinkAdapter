"""Application sessions over a Protocol port.

Start Messaging first. Pass only runtime.port to the API, for example::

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
one connection. The session property and stream_sessions() report lifecycle
and restoration outcomes. The owner stops Messaging and Transport separately.
"""

from .events import EventHandler, TypedEventHandler
from .layer import Runtime, RuntimePort, RuntimeStopped
from .session import RestorationResult, SessionStatus
from .state import StateSnapshot

__all__ = [
    "EventHandler",
    "RestorationResult",
    "Runtime",
    "RuntimePort",
    "RuntimeStopped",
    "SessionStatus",
    "StateSnapshot",
    "TypedEventHandler",
]
