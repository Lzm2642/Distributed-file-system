"""Exception hierarchy shared by the RPC layer and the services."""
from __future__ import annotations


class DFSError(Exception):
    """Base class for all project specific errors."""


class FrameError(DFSError):
    """A wire frame is malformed, empty or larger than the configured limit."""


class ConnectionClosedError(DFSError):
    """The peer closed the TCP connection in the middle of a frame."""


class RPCError(DFSError):
    """Base class for RPC failures (transport or remote handler)."""

    code = "RPC_ERROR"

    def __init__(
        self,
        message: str = "",
        *,
        code: str | None = None,
        remote_traceback: str | None = None,
        details: dict | None = None,
    ) -> None:
        super().__init__(message)
        if code is not None:
            self.code = code
        self.message = message
        self.remote_traceback = remote_traceback
        self.details = dict(details) if isinstance(details, dict) else {}

    def __str__(self) -> str:
        if self.message:
            return f"[{self.code}] {self.message}"
        return f"[{self.code}]"


class RPCConnectionError(RPCError):
    """The connection could not be established or was lost."""

    code = "CONNECTION_ERROR"


class RPCTimeoutError(RPCError):
    """No response arrived before the per-call deadline."""

    code = "TIMEOUT"


class RemoteError(RPCError):
    """The remote handler raised an exception."""

    code = "REMOTE_ERROR"
