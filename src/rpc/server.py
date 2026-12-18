"""Threaded RPC server with a method registry and fault-injection hooks.

Usage::

    server = RPCServer("mds", "127.0.0.1", 8000)

    @server.method
    def ping():
        return {"pong": True}

    server.start()        # background thread (used by tests and clients)
    server.serve_forever()  # blocking (used by process entry points)
"""
from __future__ import annotations

import json
import logging
import socket
import socketserver
import threading
import time
import traceback
from typing import Any, Callable

from src.common.errors import ConnectionClosedError, FrameError
from src.rpc.fault import FaultConfig
from src.rpc.framing import recv_message, send_message

Handler = Callable[..., Any]


class _ThreadedTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    # Fast restarts on Windows: rebind while old sockets sit in TIME_WAIT.
    allow_reuse_address = True
    daemon_threads = True
    block_on_close = False


class _RequestHandler(socketserver.BaseRequestHandler):
    """Serve many requests per connection until the peer disconnects."""

    def handle(self) -> None:
        owner: "RPCServer" = self.server.owner  # type: ignore[attr-defined]
        sock: socket.socket = self.request
        owner._register_connection(sock)
        try:
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            while True:
                try:
                    request = recv_message(sock)
                except (ConnectionClosedError, FrameError, OSError):
                    break
                response = owner.dispatch(request)
                if response is None:
                    # Fault injection asked us to behave like a lost packet:
                    # close the connection without sending anything back.
                    break
                try:
                    send_message(sock, response)
                except (FrameError, OSError):
                    break
        finally:
            owner._unregister_connection(sock)


class RPCServer:
    def __init__(
        self,
        component: str,
        host: str,
        port: int,
        *,
        fault: FaultConfig | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.component = component
        self.fault = fault or FaultConfig()
        self.logger = logger or logging.getLogger(f"rpc.{component}")
        self._handlers: dict[str, Handler] = {}
        self._tcp = _ThreadedTCPServer((host, port), _RequestHandler)
        self._tcp.owner = self  # type: ignore[attr-defined]
        self._thread: threading.Thread | None = None
        self._shutdown_hooks: list[Callable[[], None]] = []
        self._hooks_ran = False
        self._connections: set[socket.socket] = set()
        self._connections_lock = threading.Lock()

    # ------------------------------------------------------------------ info
    @property
    def host(self) -> str:
        return self._tcp.server_address[0]

    @property
    def port(self) -> int:
        return self._tcp.server_address[1]

    def methods(self) -> list[str]:
        return sorted(self._handlers)

    # -------------------------------------------------------------- registry
    def register(self, name: str, handler: Handler) -> Handler:
        if name in self._handlers:
            raise ValueError(f"method already registered: {name}")
        self._handlers[name] = handler
        return handler

    def method(self, func: Handler | None = None, *, name: str | None = None):
        """Decorator: ``@server.method`` or ``@server.method(name="rpc_name")``."""

        def decorator(fn: Handler) -> Handler:
            self.register(name or fn.__name__, fn)
            return fn

        return decorator(func) if func is not None else decorator

    def set_fault(self, fault: FaultConfig) -> None:
        self.fault = fault
        self.logger.warning("fault configuration replaced: %s", fault.describe())

    def add_shutdown_hook(self, hook: Callable[[], None]) -> None:
        self._shutdown_hooks.append(hook)

    def _register_connection(self, sock: socket.socket) -> None:
        with self._connections_lock:
            self._connections.add(sock)

    def _unregister_connection(self, sock: socket.socket) -> None:
        with self._connections_lock:
            self._connections.discard(sock)

    def _close_connections(self) -> None:
        with self._connections_lock:
            connections = list(self._connections)
            self._connections.clear()
        for sock in connections:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    # -------------------------------------------------------------- dispatch
    def dispatch(self, request: dict) -> dict | None:
        request_id = request.get("id")
        method = request.get("method")
        params = request.get("params") or {}
        if not isinstance(method, str):
            return self._error(request_id, "BAD_REQUEST", "missing 'method'")
        if not isinstance(params, dict):
            return self._error(request_id, "BAD_REQUEST", "'params' must be an object")

        delay_s, drop = self.fault.plan(method)
        if delay_s > 0:
            time.sleep(delay_s)
        if drop:
            self.logger.warning(
                "fault injection: dropped request id=%s method=%s", request_id, method
            )
            return None

        handler = self._handlers.get(method)
        self.logger.debug("dispatch id=%s method=%s", request_id, method)
        if handler is None:
            return self._error(
                request_id, "NO_SUCH_METHOD", f"unknown method: {method}"
            )
        try:
            result = handler(**params)
            # Fail fast on results that cannot travel over JSON, instead of
            # silently breaking the connection during serialisation.
            json.dumps(result)
            return {"id": request_id, "ok": True, "result": result}
        except Exception as exc:  # noqa: BLE001 - report every failure to the caller
            self.logger.exception("handler %s failed (id=%s)", method, request_id)
            code = getattr(exc, "wire_code", None) or type(exc).__name__
            return self._error(
                request_id,
                code,
                str(exc),
                traceback.format_exc(),
                getattr(exc, "details", None),
            )

    @staticmethod
    def _error(
        request_id: Any,
        code: str,
        message: str,
        tb: str | None = None,
        details: dict | None = None,
    ) -> dict:
        error: dict[str, Any] = {"code": code, "message": message}
        if tb:
            error["traceback"] = tb
        if isinstance(details, dict) and details:
            error["details"] = details
        return {"id": request_id, "ok": False, "error": error}

    # -------------------------------------------------------------- lifecycle
    def start(self) -> "RPCServer":
        if self._thread is not None:
            raise RuntimeError("server already started")
        self._thread = threading.Thread(
            target=self._tcp.serve_forever,
            name=f"rpc-{self.component}",
            daemon=True,
        )
        self._thread.start()
        self.logger.info(
            "%s RPC server started on %s:%s", self.component, self.host, self.port
        )
        return self

    def serve_forever(self) -> None:
        self.logger.info(
            "%s RPC server listening on %s:%s", self.component, self.host, self.port
        )
        self.logger.info("fault injection: %s", self.fault.describe())
        self._tcp.serve_forever()

    def stop(self) -> None:
        if self._thread is not None:
            self._tcp.shutdown()
            self._thread.join(timeout=3.0)
        self._tcp.server_close()
        self._close_connections()
        if not self._hooks_ran:
            self._hooks_ran = True
            for hook in self._shutdown_hooks:
                try:
                    hook()
                except Exception:  # noqa: BLE001 - shutdown continues for every hook
                    self.logger.exception("shutdown hook failed for %s", self.component)
        self.logger.info("%s RPC server stopped", self.component)
