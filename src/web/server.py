"""Local Web console backend for the DFS (standard library only).

Start with::

    python -m src.web.server --port 8080

The page talks to this process over small JSON endpoints. The backend keeps a
pool of long-lived ``DFSClient`` instances (one per browser-chosen client name)
so memory/disk caches, lease handling and push-invalidation listeners behave
exactly like the normal library/CLI, while also exposing MDS inspection data
(heartbeats, leases, replica table, repair history) and simple DN fault
buttons (kill/restart via ``run/pids.json``).
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import signal
import subprocess
import sys
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from src.client.fs import ClientError, DFSClient
from src.common.config import (
    CACHE_DIR,
    DEFAULT_HOST,
    DN_PORTS,
    LOG_DIR,
    MDS_PORT,
    PROJECT_ROOT,
)
from src.common.errors import RPCError, RemoteError
from src.common.logutil import setup_logging
from src.rpc.client import RPCClient

CLIENT_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]{1,32}$")
COMPONENT_RE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")
MAX_BODY_BYTES = 16 * 1024 * 1024
INDEX_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html")


def _safe_limit(value, default: int = 100, maximum: int = 500) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError):
        number = default
    return max(1, min(number, maximum))


class ConsoleBackend:
    def __init__(
        self,
        *,
        host: str = DEFAULT_HOST,
        mds_port: int = MDS_PORT,
        dn_ports: dict[str, int] | None = None,
        log_dir: str = LOG_DIR,
        cache_root: str | None = None,
        pids_file: str | None = None,
        rpc_timeout: float = 5.0,
        logger: logging.Logger | None = None,
    ) -> None:
        self.host = host
        self.mds_port = int(mds_port)
        self.dn_ports = {
            str(k): int(v) for k, v in (dn_ports or DN_PORTS).items()
        }
        if not self.dn_ports:
            raise ValueError("at least one data node must be configured")
        self.log_dir = log_dir
        self.cache_root = cache_root or CACHE_DIR
        self.pids_file = pids_file or os.path.join(
            PROJECT_ROOT, "run", "pids.json"
        )
        self.rpc_timeout = float(rpc_timeout)
        self.logger = logger or logging.getLogger("web")
        os.makedirs(self.log_dir, exist_ok=True)
        os.makedirs(self.cache_root, exist_ok=True)
        self._mds = RPCClient(
            "web-console.mds",
            self.host,
            self.mds_port,
            timeout=self.rpc_timeout,
        )
        self._lock = threading.RLock()
        self._op_lock = threading.RLock()
        self._clients: dict[str, DFSClient] = {}
        self._closed = False

    # ----------------------------------------------------------- lifecycle
    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            clients = list(self._clients.values())
            self._clients.clear()
        for client in clients:
            try:
                client.close()
            except Exception:  # noqa: BLE001 - best effort on shutdown
                self.logger.exception("failed to close cached web client")
        try:
            self._mds.close()
        except Exception:  # noqa: BLE001
            pass

    # ------------------------------------------------------------ clients
    def _validate_client(self, name) -> str:
        text = str(name or "web1").strip()
        if not CLIENT_NAME_RE.match(text):
            raise ValueError(
                "invalid client name (allowed: 1-32 chars of [A-Za-z0-9_.-])"
            )
        return text

    def _get_client(self, name: str) -> DFSClient:
        name = self._validate_client(name)
        with self._lock:
            if self._closed:
                raise RuntimeError("web console backend is closed")
            client = self._clients.get(name)
            if client is None:
                client = DFSClient(
                    host=self.host,
                    mds_port=self.mds_port,
                    dn_ports=self.dn_ports,
                    client_name=name,
                    log_dir=self.log_dir,
                    cache_dir=os.path.join(self.cache_root, name),
                )
                self._clients[name] = client
            return client

    def _run_client(self, name, func):
        client_name = self._validate_client(name)
        with self._op_lock:
            client = self._get_client(client_name)
            return func(client)

    def client_stats(self) -> dict:
        with self._lock:
            items = list(self._clients.items())
        stats: dict[str, dict] = {}
        for name, client in items:
            try:
                cache = client.cache_stats()
            except Exception:  # noqa: BLE001
                cache = {}
            stats[name] = {
                "name": name,
                "client_id": client.client_id,
                "push_registered": bool(getattr(client, "_registered", False)),
                "cache": cache,
            }
        return stats

    # -------------------------------------------------------------- status
    def _ping_node(self, host: str, port: int, timeout: float = 0.8) -> dict:
        client = RPCClient("web.ping", host, port, timeout=timeout)
        try:
            return {"ok": True, "info": client.call("ping")}
        except Exception as exc:  # noqa: BLE001
            return {"ok": False, "error": str(exc)}
        finally:
            client.close()

    def status(self) -> dict:
        errors: dict[str, str] = {}

        def call_mds(method: str, **params):
            try:
                return self._mds.call(method, **params)
            except Exception as exc:  # noqa: BLE001
                code = getattr(exc, "code", type(exc).__name__)
                errors[method] = f"{code}: {exc}"
                return None

        mds_ping = call_mds("ping")
        dn_monitor = None
        leases = None
        pending = None
        history = None
        replicas = None
        mds_clients = None
        if mds_ping is not None:
            dn_monitor = call_mds("dn_status")
            leases = call_mds("list_leases")
            pending = call_mds("pending_repairs")
            history = call_mds("repair_history", limit=30)
            replicas = call_mds("replica_table")
            mds_clients = call_mds("list_clients")
        return {
            "time": time.time(),
            "host": self.host,
            "mds_port": self.mds_port,
            "dn_ports": dict(self.dn_ports),
            "mds": mds_ping,
            "dn_monitor": dn_monitor,
            "dns_pings": {
                name: self._ping_node(self.host, port)
                for name, port in self.dn_ports.items()
            },
            "leases": leases,
            "pending_repairs": pending,
            "repair_history": history,
            "replica_table": replicas,
            "mds_clients": mds_clients,
            "web_clients": self.client_stats(),
            "errors": errors,
        }

    def replicas(self) -> dict:
        return self._mds.call("replica_table")

    def repairs(self) -> dict:
        pending = self._mds.call("pending_repairs")
        history = self._mds.call("repair_history", limit=100)
        return {"pending": pending, "history": history}

    # ---------------------------------------------------------- file APIs
    def ls(self, path: str = "/", client: str = "web1") -> dict:
        return self._run_client(client, lambda c: c.ls(path or "/"))

    def stat(self, path: str, client: str = "web1") -> dict:
        return self._run_client(client, lambda c: c.stat(path))

    def mkdir(self, path: str, client: str = "web1") -> dict:
        return self._run_client(client, lambda c: c.mkdir(path))

    def touch(self, path: str, client: str = "web1") -> dict:
        return self._run_client(client, lambda c: c.touch(path))

    def write(self, path: str, content: str, client: str = "web1") -> dict:
        if not isinstance(content, str):
            raise ValueError("content must be a string")
        return self._run_client(client, lambda c: c.write(path, content))

    def read(self, path: str, client: str = "web1") -> dict:
        data = self._run_client(client, lambda c: c.read(path))
        try:
            text = data.decode("utf-8")
            is_binary = False
        except UnicodeDecodeError:
            text = data.decode("utf-8", errors="replace")
            is_binary = True
        return {
            "path": path,
            "size": len(data),
            "is_binary": is_binary,
            "content": text,
        }

    def rm(self, path: str, client: str = "web1") -> dict:
        return self._run_client(client, lambda c: c.rm(path))

    # ---------------------------------------------------------- repair APIs
    def repair_now(self) -> dict:
        return self._mds.call("repair_now", scrub=True, timeout=30.0)

    # ------------------------------------------------------------ logs API
    def ops(self, client: str = "web1", limit=100) -> dict:
        name = self._validate_client(client)
        limit = _safe_limit(limit, default=100, maximum=500)
        path = os.path.join(self.log_dir, f"ops-{name}.log")
        entries: list[dict] = []
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8", errors="replace") as fh:
                lines = deque(fh, maxlen=limit)
            for line in lines:
                line = line.strip()
                if not line:
                    continue
                try:
                    entries.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
        return {"client": name, "count": len(entries), "entries": entries}

    def log_tail(self, component: str = "mds", limit=120) -> dict:
        name = str(component or "mds").strip()
        if not COMPONENT_RE.match(name) or ".." in name:
            raise ValueError("invalid log component name")
        limit = _safe_limit(limit, default=120, maximum=1000)
        path = os.path.join(self.log_dir, f"{name}.log")
        lines: list[str] = []
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8", errors="replace") as fh:
                lines = [line.rstrip("\n") for line in deque(fh, maxlen=limit)]
        return {
            "component": name,
            "count": len(lines),
            "lines": lines,
            "missing": not os.path.exists(path),
        }

    # ------------------------------------------------------- DN fault APIs
    def _validate_dn(self, name) -> str:
        text = str(name or "").strip()
        if text not in self.dn_ports:
            raise ValueError(
                f"unknown data node: {name!r} (expected one of {sorted(self.dn_ports)})"
            )
        return text

    def _load_pids(self) -> list[dict]:
        if not os.path.exists(self.pids_file):
            return []
        try:
            with open(self.pids_file, "r", encoding="utf-8") as fh:
                data = json.load(fh)
        except (OSError, json.JSONDecodeError):
            return []
        if isinstance(data, dict):
            return [data]
        if isinstance(data, list):
            return [item for item in data if isinstance(item, dict)]
        return []

    def _save_pids(self, entries: list[dict]) -> None:
        directory = os.path.dirname(self.pids_file)
        if directory:
            os.makedirs(directory, exist_ok=True)
        with open(self.pids_file, "w", encoding="utf-8") as fh:
            json.dump(entries, fh, ensure_ascii=False, indent=2)

    def _pid_alive(self, pid: int) -> bool:
        if pid <= 0:
            return False
        if os.name == "nt":
            try:
                result = subprocess.run(
                    ["tasklist", "/FI", f"PID eq {pid}", "/NH"],
                    capture_output=True,
                    text=True,
                    timeout=5.0,
                )
            except (OSError, subprocess.SubprocessError):
                return False
            return str(pid) in (result.stdout or "")
        try:
            os.kill(pid, 0)
            return True
        except OSError:
            return False

    def kill_dn(self, name) -> dict:
        dn_id = self._validate_dn(name)
        entries = self._load_pids()
        target = next(
            (item for item in entries if item.get("name") == dn_id), None
        )
        if target is None:
            raise ValueError(
                f"no pid entry for {dn_id} in {self.pids_file}; "
                "start the cluster with scripts\\start_all.ps1 first"
            )
        try:
            pid = int(target.get("pid"))
        except (TypeError, ValueError) as exc:
            raise ValueError(f"invalid pid in {self.pids_file}: {target!r}") from exc
        if not self._pid_alive(pid):
            return {
                "name": dn_id,
                "pid": pid,
                "killed": False,
                "message": "process is already gone",
            }
        if os.name == "nt":
            result = subprocess.run(
                ["taskkill", "/PID", str(pid), "/F"],
                capture_output=True,
                text=True,
                timeout=10.0,
            )
            killed = result.returncode == 0
            message = ((result.stdout or "") + (result.stderr or "")).strip()
        else:
            os.kill(pid, signal.SIGTERM)
            killed = True
            message = "SIGTERM sent"
        self.logger.warning(
            "web console kill DN %s pid=%s killed=%s", dn_id, pid, killed
        )
        return {
            "name": dn_id,
            "pid": pid,
            "killed": killed,
            "message": message,
        }

    def start_dn(self, name) -> dict:
        dn_id = self._validate_dn(name)
        entries = self._load_pids()
        existing = next(
            (item for item in entries if item.get("name") == dn_id), None
        )
        if existing is not None:
            try:
                existing_pid = int(existing.get("pid"))
            except (TypeError, ValueError):
                existing_pid = 0
            if existing_pid and self._pid_alive(existing_pid):
                return {
                    "name": dn_id,
                    "pid": existing_pid,
                    "started": False,
                    "message": f"{dn_id} is already running",
                }
        command = [
            sys.executable,
            "-m",
            "src.dn.server",
            "--dn-id",
            dn_id,
            "--host",
            self.host,
            "--port",
            str(self.dn_ports[dn_id]),
            "--mds-host",
            self.host,
            "--mds-port",
            str(self.mds_port),
            "--log-dir",
            self.log_dir,
        ]
        creationflags = 0
        if os.name == "nt":
            creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        process = subprocess.Popen(
            command,
            cwd=PROJECT_ROOT,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=creationflags,
        )
        entries = [
            item for item in entries if item.get("name") != dn_id
        ]
        entries.append(
            {
                "name": dn_id,
                "pid": process.pid,
                "started": time.strftime("%Y-%m-%dT%H:%M:%S"),
                "source": "web-console",
            }
        )
        self._save_pids(entries)
        self.logger.warning(
            "web console started DN %s pid=%s", dn_id, process.pid
        )
        return {
            "name": dn_id,
            "pid": process.pid,
            "started": True,
            "message": f"{dn_id} started (pid={process.pid})",
        }


class _ConsoleHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class ConsoleHandler(BaseHTTPRequestHandler):
    server_version = "DFSWebConsole/1.0"

    @property
    def backend(self) -> ConsoleBackend:
        return self.server.backend  # type: ignore[attr-defined]

    def log_message(self, fmt: str, *args) -> None:  # noqa: A003
        try:
            self.backend.logger.debug("HTTP " + fmt, *args)
        except Exception:  # noqa: BLE001
            pass

    # ------------------------------------------------------------- helpers
    def _send_bytes(self, body: bytes, content_type: str, status: int = 200) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except OSError:
            pass

    def _send_json(self, payload: dict, status: int = 200) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self._send_bytes(body, "application/json; charset=utf-8", status)

    def _query(self, query: dict, name: str, default: str = "") -> str:
        values = query.get(name)
        if not values:
            return default
        return values[0]

    def _read_json_body(self) -> dict:
        length_raw = self.headers.get("Content-Length", "0")
        try:
            length = int(length_raw)
        except ValueError as exc:
            raise ValueError("invalid Content-Length") from exc
        if length < 0 or length > MAX_BODY_BYTES:
            raise ValueError(f"request body too large (limit {MAX_BODY_BYTES} bytes)")
        raw = self.rfile.read(length) if length else b""
        if not raw.strip():
            return {}
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"invalid JSON body: {exc}") from exc
        if not isinstance(payload, dict):
            raise ValueError("JSON body must be an object")
        return payload

    def _send_result(self, func) -> None:
        try:
            result = func()
        except RemoteError as exc:
            self._send_json(
                {
                    "ok": False,
                    "error": {
                        "code": getattr(exc, "code", "REMOTE_ERROR"),
                        "message": str(exc),
                        "details": getattr(exc, "details", {}) or {},
                    },
                },
                status=400,
            )
        except ClientError as exc:
            self._send_json(
                {
                    "ok": False,
                    "error": {
                        "code": getattr(exc, "code", "CLIENT_ERROR"),
                        "message": str(exc),
                    },
                },
                status=400,
            )
        except RPCError as exc:
            self._send_json(
                {
                    "ok": False,
                    "error": {
                        "code": getattr(exc, "code", "RPC_ERROR"),
                        "message": str(exc),
                    },
                },
                status=502,
            )
        except ValueError as exc:
            self._send_json(
                {
                    "ok": False,
                    "error": {"code": "BAD_REQUEST", "message": str(exc)},
                },
                status=400,
            )
        except Exception as exc:  # noqa: BLE001
            self.backend.logger.exception("web API error")
            self._send_json(
                {
                    "ok": False,
                    "error": {
                        "code": type(exc).__name__,
                        "message": str(exc),
                    },
                },
                status=500,
            )
        else:
            self._send_json({"ok": True, "result": result})

    # --------------------------------------------------------------- routes
    def do_GET(self) -> None:  # noqa: N802
        parsed = urlsplit(self.path)
        route = parsed.path
        query = parse_qs(parsed.query, keep_blank_values=True)

        if route in ("/", "/index.html"):
            try:
                with open(INDEX_PATH, "rb") as fh:
                    html = fh.read()
            except OSError as exc:
                self._send_bytes(
                    f"index.html not found: {exc}".encode("utf-8"),
                    "text/plain; charset=utf-8",
                    404,
                )
                return
            self._send_bytes(html, "text/html; charset=utf-8")
            return

        if route == "/api/status":
            self._send_result(self.backend.status)
            return
        if route == "/api/replicas":
            self._send_result(self.backend.replicas)
            return
        if route == "/api/repairs":
            self._send_result(self.backend.repairs)
            return
        if route == "/api/ls":
            self._send_result(
                lambda: self.backend.ls(
                    self._query(query, "path", "/") or "/",
                    self._query(query, "client", "web1"),
                )
            )
            return
        if route == "/api/stat":
            path = self._query(query, "path")
            self._send_result(
                lambda: self.backend.stat(
                    path, self._query(query, "client", "web1")
                )
            )
            return
        if route == "/api/read":
            path = self._query(query, "path")
            self._send_result(
                lambda: self.backend.read(
                    path, self._query(query, "client", "web1")
                )
            )
            return
        if route == "/api/ops":
            self._send_result(
                lambda: self.backend.ops(
                    self._query(query, "client", "web1"),
                    self._query(query, "limit", "100"),
                )
            )
            return
        if route == "/api/logs":
            self._send_result(
                lambda: self.backend.log_tail(
                    self._query(query, "component", "mds"),
                    self._query(query, "limit", "120"),
                )
            )
            return
        self._send_json(
            {"ok": False, "error": {"code": "NOT_FOUND", "message": route}},
            status=404,
        )

    def do_POST(self) -> None:  # noqa: N802
        route = urlsplit(self.path).path
        try:
            payload = self._read_json_body()
        except ValueError as exc:
            self._send_json(
                {"ok": False, "error": {"code": "BAD_REQUEST", "message": str(exc)}},
                status=400,
            )
            return

        if route == "/api/mkdir":
            self._send_result(
                lambda: self.backend.mkdir(
                    str(payload.get("path", "")),
                    str(payload.get("client", "web1")),
                )
            )
            return
        if route == "/api/touch":
            self._send_result(
                lambda: self.backend.touch(
                    str(payload.get("path", "")),
                    str(payload.get("client", "web1")),
                )
            )
            return
        if route == "/api/write":
            self._send_result(
                lambda: self.backend.write(
                    str(payload.get("path", "")),
                    payload.get("content", ""),
                    str(payload.get("client", "web1")),
                )
            )
            return
        if route == "/api/rm":
            self._send_result(
                lambda: self.backend.rm(
                    str(payload.get("path", "")),
                    str(payload.get("client", "web1")),
                )
            )
            return
        if route == "/api/repair_now":
            self._send_result(self.backend.repair_now)
            return
        if route == "/api/kill_dn":
            self._send_result(
                lambda: self.backend.kill_dn(payload.get("name", ""))
            )
            return
        if route == "/api/start_dn":
            self._send_result(
                lambda: self.backend.start_dn(payload.get("name", ""))
            )
            return
        self._send_json(
            {"ok": False, "error": {"code": "NOT_FOUND", "message": route}},
            status=404,
        )


def make_http_server(
    backend: ConsoleBackend, host: str = "127.0.0.1", port: int = 0
) -> _ConsoleHTTPServer:
    httpd = _ConsoleHTTPServer((host, int(port)), ConsoleHandler)
    httpd.backend = backend  # type: ignore[attr-defined]
    return httpd


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="DFS local Web console")
    parser.add_argument("--host", default=DEFAULT_HOST, help="cluster host")
    parser.add_argument("--bind-host", default=None, help="HTTP bind host (default: --host)")
    parser.add_argument("--port", type=int, default=8080, help="HTTP port")
    parser.add_argument("--mds-port", type=int, default=MDS_PORT)
    parser.add_argument("--dn1-port", type=int, default=DN_PORTS["dn1"])
    parser.add_argument("--dn2-port", type=int, default=DN_PORTS["dn2"])
    parser.add_argument("--log-dir", default=LOG_DIR)
    parser.add_argument("--cache-dir", default=CACHE_DIR)
    parser.add_argument("--pids-file", default=None)
    args = parser.parse_args(argv)

    logger = setup_logging("web", log_dir=args.log_dir)
    backend = ConsoleBackend(
        host=args.host,
        mds_port=args.mds_port,
        dn_ports={"dn1": args.dn1_port, "dn2": args.dn2_port},
        log_dir=args.log_dir,
        cache_root=args.cache_dir,
        pids_file=args.pids_file,
        logger=logger,
    )
    bind_host = args.bind_host or args.host
    httpd = make_http_server(backend, bind_host, args.port)
    url_host = "127.0.0.1" if bind_host in ("0.0.0.0", "::") else bind_host
    print(
        f"DFS Web Console: http://{url_host}:{httpd.server_address[1]}  "
        f"(MDS {args.host}:{args.mds_port})"
    )
    logger.info(
        "web console listening on %s:%s (mds=%s:%s)",
        bind_host, httpd.server_address[1], args.host, args.mds_port,
    )
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        logger.info("web console interrupted, shutting down")
    finally:
        httpd.server_close()
        backend.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
