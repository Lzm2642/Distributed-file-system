"""D19 bonus: parallel chunk upload and download."""
from __future__ import annotations

import os
import tempfile
import threading
import time
import unittest
from unittest import mock

from src.client.fs import DFSClient
from src.dn.server import build_server as build_dn
from src.mds.server import build_server as build_mds


class ParallelIoBonusTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = self.tmp.name
        self.log_dir = os.path.join(self.root, "logs")
        self.mds = build_mds("127.0.0.1", 0, data_dir=os.path.join(self.root, "mds"))
        self.dn1 = build_dn("dn1", "127.0.0.1", 0, data_dir=os.path.join(self.root, "dn1"))
        self.dn2 = build_dn("dn2", "127.0.0.1", 0, data_dir=os.path.join(self.root, "dn2"))
        for server in (self.mds, self.dn1, self.dn2):
            server.start()
            self.addCleanup(self._stop_server, server)

    @staticmethod
    def _stop_server(server) -> None:
        if getattr(server, "_test_stopped", False):
            return
        server._test_stopped = True
        server.stop()
        server.store.close()

    def _client(self, name: str, *, workers: int = 4, chunk_size: int = 16) -> DFSClient:
        client = DFSClient(
            host="127.0.0.1",
            mds_port=self.mds.port,
            dn_ports={"dn1": self.dn1.port, "dn2": self.dn2.port},
            client_name=name,
            log_dir=self.log_dir,
            chunk_size=chunk_size,
            parallel_workers=workers,
            cache_dir=os.path.join(self.root, "cache", name),
        )
        self.addCleanup(client.close)
        return client

    def test_parallel_write_uploads_chunks_concurrently_and_correctly(self) -> None:
        payload = bytes(range(16)) * 8  # 8 chunks of 16 bytes
        writer = self._client("par-write", workers=4, chunk_size=16)
        original_dn = writer._dn
        lock = threading.Lock()
        state = {"active": 0, "max": 0}

        def slow_dn(dn_id: str):
            with lock:
                state["active"] += 1
                state["max"] = max(state["max"], state["active"])
            try:
                time.sleep(0.08)
                return original_dn(dn_id)
            finally:
                with lock:
                    state["active"] -= 1

        with mock.patch.object(writer, "_dn", side_effect=slow_dn):
            started = time.perf_counter()
            result = writer.write("/parallel.bin", payload)
            elapsed = time.perf_counter() - started
        self.assertEqual(result["version"], 1)
        self.assertEqual(len(result["chunks"]), 8)
        self.assertGreaterEqual(state["max"], 2, "chunks were not uploaded in parallel")
        # Sequential upload with 8 x 0.08s per-chunk gate would be >= 0.64s.
        self.assertLess(elapsed, 0.55)

        info = writer.stat("/parallel.bin")
        self.assertEqual([c["index"] for c in info["chunks"]], list(range(8)))
        for chunk in info["chunks"]:
            self.assertEqual(len(chunk["replicas"]), 2)
            value = payload[chunk["index"] * 16 : (chunk["index"] + 1) * 16]
            for server in (self.dn1, self.dn2):
                data, meta = server.store.get_chunk(chunk["chunk_id"])
                self.assertEqual(data, value)
                self.assertEqual(meta["checksum"], chunk["checksum"])

        reader = self._client("par-verify", workers=1, chunk_size=16)
        self.assertEqual(reader.read("/parallel.bin"), payload)

    def test_parallel_read_fetches_chunks_concurrently_and_keeps_order(self) -> None:
        payload = b"".join(bytes([index]) * 16 for index in range(8))
        writer = self._client("par-writer2", workers=1, chunk_size=16)
        writer.write("/parallel-read.bin", payload)
        self.assertEqual(len(writer.stat("/parallel-read.bin")["chunks"]), 8)

        reader = self._client("par-read", workers=4, chunk_size=16)
        original_fetch = reader._fetch_chunk
        lock = threading.Lock()
        state = {"active": 0, "max": 0}

        def slow_fetch(chunk: dict) -> bytes:
            with lock:
                state["active"] += 1
                state["max"] = max(state["max"], state["active"])
            try:
                time.sleep(0.08)
                return original_fetch(chunk)
            finally:
                with lock:
                    state["active"] -= 1

        with mock.patch.object(reader, "_fetch_chunk", side_effect=slow_fetch):
            started = time.perf_counter()
            data = reader.read("/parallel-read.bin")
            elapsed = time.perf_counter() - started
        self.assertEqual(data, payload)
        self.assertGreaterEqual(state["max"], 2, "chunks were not fetched in parallel")
        self.assertLess(elapsed, 0.55)
        reads = [entry for entry in self._ops("par-read") if entry["op"] == "read"]
        self.assertEqual(reads[0]["detail"]["parallel_workers"], 4)
        self.assertEqual(reads[0]["detail"]["chunks"], 8)

    def _ops(self, name: str) -> list[dict]:
        import json

        path = os.path.join(self.log_dir, f"ops-{name}.log")
        with open(path, "r", encoding="utf-8") as fh:
            return [json.loads(line) for line in fh if line.strip()]


if __name__ == "__main__":
    unittest.main()
