"""Shared in-process five-process-style cluster for T1-T5 fault tests."""
from __future__ import annotations

import json
import os
import tempfile
import time
import unittest

from src.client.fs import DFSClient
from src.dn.server import build_server as build_dn
from src.mds.server import build_server as build_mds
from src.rpc.client import RPCClient

HEARTBEAT_INTERVAL = 0.15
HEARTBEAT_MISS_LIMIT = 3


class FaultClusterTestCase(unittest.TestCase):
    heartbeat_interval = HEARTBEAT_INTERVAL
    heartbeat_miss_limit = HEARTBEAT_MISS_LIMIT

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = self.tmp.name
        self.log_dir = os.path.join(self.root, "logs")
        self.mds = self._start_mds()
        self.dn1 = self._start_dn("dn1")
        self.dn2 = self._start_dn("dn2")
        self.assertTrue(
            self._wait_until(
                lambda: self._alive_dns() >= {"dn1", "dn2"}, timeout=3.0
            ),
            f"DN heartbeats not registered: {self._dn_status()}",
        )

    def _start_mds(self, *, port: int = 0, data_dir: str | None = None):
        server = build_mds(
            "127.0.0.1",
            port,
            data_dir=data_dir or os.path.join(self.root, "mds"),
            heartbeat_interval=self.heartbeat_interval,
            heartbeat_miss_limit=self.heartbeat_miss_limit,
        )
        server.start()
        self.addCleanup(self._stop_server, server)
        return server

    def _restart_mds(self, *, crash: bool = False):
        old = self.mds
        port = old.port
        data_dir = os.path.join(self.root, "mds")
        old._test_stopped = True
        old.stop()
        if crash:
            old.store.simulate_crash()
        else:
            old.store.close()
        self.mds = self._start_mds(port=port, data_dir=data_dir)
        return self.mds

    def _start_dn(self, dn_id: str, *, data_dir: str | None = None):
        server = build_dn(
            dn_id,
            "127.0.0.1",
            0,
            data_dir=data_dir or os.path.join(self.root, dn_id),
            mds_host="127.0.0.1",
            mds_port=self.mds.port,
            heartbeat_interval=self.heartbeat_interval,
        )
        server.start()
        self.addCleanup(self._stop_server, server)
        return server

    @staticmethod
    def _stop_server(server) -> None:
        if getattr(server, "_test_stopped", False):
            return
        server._test_stopped = True
        server.stop()
        server.store.close()

    def _client(self, name: str, **kwargs) -> DFSClient:
        client = DFSClient(
            host="127.0.0.1",
            mds_port=self.mds.port,
            dn_ports={"dn1": self.dn1.port, "dn2": self.dn2.port},
            client_name=name,
            log_dir=self.log_dir,
            chunk_size=kwargs.pop("chunk_size", 64),
            cache_dir=kwargs.pop(
                "cache_dir", os.path.join(self.root, "cache", name)
            ),
            **kwargs,
        )
        self.addCleanup(client.close)
        return client

    def _rpc(self, port: int) -> RPCClient:
        client = RPCClient("fault-test", "127.0.0.1", port, timeout=5.0)
        self.addCleanup(client.close)
        return client

    def _mds(self) -> RPCClient:
        return self._rpc(self.mds.port)

    def _dn_status(self) -> dict:
        return self._mds().call("dn_status")

    def _alive_dns(self) -> set[str]:
        return set(self._dn_status().get("alive") or [])

    def _wait_until(
        self, predicate, *, timeout: float = 4.0, interval: float = 0.03
    ) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                if predicate():
                    return True
            except Exception:  # noqa: BLE001 - retry while servers start/stop
                pass
            time.sleep(interval)
        return False

    def _ops(self, name: str) -> list[dict]:
        path = os.path.join(self.log_dir, f"ops-{name}.log")
        with open(path, "r", encoding="utf-8") as fh:
            return [json.loads(line) for line in fh if line.strip()]
