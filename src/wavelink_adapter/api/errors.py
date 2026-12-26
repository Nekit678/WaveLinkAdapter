"""Translate errors at the public boundary without retrying an operation."""

from __future__ import annotations

from collections.abc import Awaitable, Iterator
from contextlib import contextmanager
from typing import TypeVar

from ..protocol import ContractError
from ..protocol.models import WaveLinkSchemaError
from ..rpc_errors import InvalidResponseError, RpcError, SendError

T = TypeVar("T")


class WaveLinkDisconnectedError(ConnectionError):
    """The session is unavailable or changed during an operation."""


class WaveLinkTimeoutError(TimeoutError):
    """The RPC deadline or readiness timeout expired."""


class WaveLinkProtocolError(RuntimeError):
    """The response envelope or its result violates the expected contract."""


class WaveLinkRpcError(RuntimeError):
    """A Wave Link rejection with the server's diagnostic fields."""

    def __init__(self, rejection: RpcError) -> None:
        self.code = rejection.code
        self.message = rejection.message
        self.data = rejection.data
        self.method = rejection.method
        self.request_id = rejection.request_id
        super().__init__(str(rejection))

    @property
    def is_invalid_params(self) -> bool:
        """Whether Wave Link returned the JSON-RPC invalid parameters code."""
        return self.code == -32602


class WaveLinkSendError(RuntimeError):
    """The request could not be encoded or sent."""


@contextmanager
def public_errors() -> Iterator[None]:
    try:
        yield
    except RpcError as exc:
        raise WaveLinkRpcError(exc) from exc
    except ContractError as exc:
        if exc.part == "params":
            raise WaveLinkSchemaError(str(exc)) from exc
        raise WaveLinkProtocolError(str(exc)) from exc
    except InvalidResponseError as exc:
        raise WaveLinkProtocolError(str(exc)) from exc
    except SendError as exc:
        raise WaveLinkSendError(str(exc)) from exc
    except TimeoutError as exc:
        raise WaveLinkTimeoutError(str(exc) or "Wave Link timed out") from exc
    except ConnectionError as exc:
        raise WaveLinkDisconnectedError(str(exc) or "Wave Link session closed") from exc


async def invoke(operation: Awaitable[T]) -> T:
    """Preserve the result type selected by the Runtime port's overloads."""
    with public_errors():
        return await operation
