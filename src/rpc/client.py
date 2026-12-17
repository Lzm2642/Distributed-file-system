"""Thread-safe RPC client with reconnect-on-failure semantics.

One client owns one persistent TCP connection guarded by a lock. When a call
fails (timeout, dropped request, peer restart) the connection is closed and the
next call reconnects automatically, which keeps the call sites simple.
"""
from __future__ import annotations

import itertools
import logging
import socket
import threading
from typing import Any

from src.common.config import RPC_TIMEOUT
from src.common.errors import (
    ConnectionClosedError,
    FrameError,
    RPCConnectionError,
    RPCError,
    RPCTimeoutError,
    RemoteError,
)
from src.rpc.framing import recv_message, send_message


class RPCClient:
    def __init__(
        self,
        component: str,
        host: str,
        port: int,
        *,
        timeout: float = RPC_TIMEOUT,
        logger: logging.Logger | None = None,
    ) -> None:
        self.component = component
        self.host = host
        self.port = port
        self.timeout = timeout
        self.logger = logger or logging.getLogger(f"rpc.{component}")
        self._sock: socket.socket | None = None
        self._lock = threading.Lock()
        self._ids = itertools.count(1)

    # -------------------------------------------------------------- lifecycle
    def __enter__(self) -> "RPCClient":
        self._ensure_connection()
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    def _ensure_connection(self) -> socket.socket:
        if self._sock is not None:
            return self._sock
        try:
            sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        except OSError as exc:
            raise RPCConnectionError(
                f"cannot connect to {self.host}:{self.port}: {exc}"
            ) from exc
        sock.settimeout(self.timeout)
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        self._sock = sock
        self.logger.debug("connected to %s:%s", self.host, self.port)
        return sock

    def close(self) -> None:
        sock, self._sock = self._sock, None
        if sock is None:
            return
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            sock.close()
        except OSError:
            pass

    # ------------------------------------------------------------- invocation
    def call(
        self,
        method: str,
        params: dict | None = None,
        *,
        timeout: float | None = None,
        **kwargs: Any,
    ) -> Any:
        payload = dict(params or {})
        payload.update(kwargs)
        deadline = self.timeout if timeout is None else timeout

        with self._lock:
            sock = self._ensure_connection()
            request_id = next(self._ids)
            request = {"id": request_id, "method": method, "params": payload}
            sock.settimeout(deadline)
            try:
                send_message(sock, request)
                response = recv_message(sock)
            except socket.timeout as exc:
                self.close()
                raise RPCTimeoutError(
                    f"{method} timed out after {deadline}s"
                ) from exc
            except (ConnectionClosedError, FrameError, OSError) as exc:
                self.close()
                raise RPCConnectionError(f"{method} failed: {exc}") from exc
            except BaseException:
                self.close()
                raise

            if response.get("id") != request_id:
                self.close()
                raise RPCError(
                    f"response id mismatch: expected {request_id}, "
                    f"got {response.get('id')}"
                )
            if response.get("ok") is not True:
                error = response.get("error") or {}
                raise RemoteError(
                    error.get("message", "remote call failed"),
                    code=error.get("code", "REMOTE_ERROR"),
                    remote_traceback=error.get("traceback"),
                    details=error.get("details"),
                )
            return response.get("result")
