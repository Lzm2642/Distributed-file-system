"""In-memory registry of live client invalidation endpoints.

Clients call ``register_client(client_id, host, port)`` after starting their
invalidation listener. ``commit_write`` and file deletes then push
``invalidate(file_id, version)`` to every registered endpoint. The registry is
volatile like leases: after an MDS restart clients simply re-register on their
next operation (and version checks plus TTL still protect the cache).
"""
from __future__ import annotations

import logging
import threading
import time


class InvalidClientError(Exception):
    pass


class ClientRegistry:
    def __init__(self, *, logger: logging.Logger | None = None) -> None:
        self.logger = logger or logging.getLogger("mds.clients")
        self._lock = threading.RLock()
        self._clients: dict[str, dict] = {}

    def register(self, client_id: str, host: str, port: int) -> dict:
        if not isinstance(client_id, str) or not client_id.strip():
            raise InvalidClientError("client_id must be a non-empty string")
        if not isinstance(host, str) or not host.strip():
            raise InvalidClientError("host must be a non-empty string")
        try:
            port = int(port)
        except (TypeError, ValueError) as exc:
            raise InvalidClientError(f"invalid client port: {port!r}") from exc
        if not 0 < port < 65536:
            raise InvalidClientError(f"client port out of range: {port}")
        client_id = client_id.strip()
        now = time.time()
        with self._lock:
            previous = self._clients.get(client_id)
            self._clients[client_id] = {
                "client_id": client_id,
                "host": host.strip(),
                "port": port,
                "registered_at": previous["registered_at"] if previous else now,
                "updated_at": now,
            }
            count = len(self._clients)
        self.logger.info(
            "client registered id=%s endpoint=%s:%s total=%s",
            client_id, host, port, count,
        )
        return {"registered": True, "client_id": client_id, "count": count}

    def unregister(self, client_id: str) -> dict:
        with self._lock:
            removed = self._clients.pop(str(client_id), None)
            count = len(self._clients)
        if removed is not None:
            self.logger.info(
                "client unregistered id=%s endpoint=%s:%s",
                client_id, removed["host"], removed["port"],
            )
        return {
            "unregistered": removed is not None,
            "client_id": str(client_id),
            "count": count,
        }

    def snapshot(self) -> list[dict]:
        with self._lock:
            return [dict(item) for item in self._clients.values()]

    def list_clients(self) -> dict:
        with self._lock:
            clients = [
                dict(self._clients[cid]) for cid in sorted(self._clients)
            ]
        return {"count": len(clients), "clients": clients}
