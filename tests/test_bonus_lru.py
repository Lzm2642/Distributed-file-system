"""D19 bonus: LRU client cache replacement."""
from __future__ import annotations

import os
import tempfile
import unittest

from src.client.fs import DFSClient
from src.dn.server import build_server as build_dn
from src.mds.server import build_server as build_mds


class LruCacheBonusTest(unittest.TestCase):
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

    def _client(self, name: str, *, cache_dir: str, capacity: int = 2) -> DFSClient:
        client = DFSClient(
            host="127.0.0.1",
            mds_port=self.mds.port,
            dn_ports={"dn1": self.dn1.port, "dn2": self.dn2.port},
            client_name=name,
            log_dir=self.log_dir,
            chunk_size=1024,
            cache_dir=cache_dir,
            cache_capacity=capacity,
        )
        self.addCleanup(client.close)
        return client

    @staticmethod
    def _cache_paths(cache_dir: str, inode_id: int) -> tuple[str, str]:
        base = os.path.join(cache_dir, "v1", f"inode-{inode_id}")
        return base + ".json", base + ".bin"

    def test_lru_evicts_least_recently_used_entry_and_disk_files(self) -> None:
        cache_dir = os.path.join(self.root, "cache-lru")
        client = self._client("lru", cache_dir=cache_dir, capacity=2)
        for name in ("a", "b", "c"):
            client.write(f"/{name}.bin", f"payload-{name}".encode())

        infos = {name: client.stat(f"/{name}.bin") for name in ("a", "b", "c")}
        self.assertEqual(client.read("/a.bin"), b"payload-a")
        self.assertEqual(client.read("/b.bin"), b"payload-b")
        self.assertEqual(client.cache_stats()["memory_entries"], 2)

        # Touch A so A is most-recently-used; B becomes the LRU victim.
        self.assertEqual(client.read("/a.bin"), b"payload-a")
        self.assertEqual(client.read("/c.bin"), b"payload-c")
        stats = client.cache_stats()
        self.assertEqual(stats["capacity"], 2)
        self.assertEqual(stats["memory_entries"], 2)
        self.assertEqual(stats["lru_evictions"], 1)

        b_meta, b_bin = self._cache_paths(cache_dir, infos["b"]["id"])
        a_meta, a_bin = self._cache_paths(cache_dir, infos["a"]["id"])
        c_meta, c_bin = self._cache_paths(cache_dir, infos["c"]["id"])
        self.assertFalse(os.path.exists(b_meta))
        self.assertFalse(os.path.exists(b_bin))
        self.assertTrue(os.path.exists(a_meta))
        self.assertTrue(os.path.exists(a_bin))
        self.assertTrue(os.path.exists(c_meta))
        self.assertTrue(os.path.exists(c_bin))

        # B misses (evicted) and its store then evicts A (now LRU).
        self.assertEqual(client.read("/b.bin"), b"payload-b")
        reads = [entry for entry in self._ops("lru") if entry["op"] == "read"]
        self.assertEqual(reads[-1]["detail"]["cache"], "miss")
        self.assertEqual(reads[-1]["detail"]["cache_reason"], "cold")
        self.assertEqual(client.cache_stats()["lru_evictions"], 2)
        self.assertFalse(os.path.exists(a_meta))
        self.assertFalse(os.path.exists(a_bin))
        self.assertEqual(client.read("/b.bin"), b"payload-b")
        self.assertEqual(client.cache_stats()["lru_evictions"], 2)

    def test_lru_capacity_restored_client_and_disk_touch(self) -> None:
        cache_dir = os.path.join(self.root, "cache-lru-reopen")
        first = self._client("lru1", cache_dir=cache_dir, capacity=2)
        for name in ("a", "b"):
            first.write(f"/{name}.bin", f"data-{name}".encode())
        infos = {name: first.stat(f"/{name}.bin") for name in ("a", "b")}
        self.assertEqual(first.read("/a.bin"), b"data-a")
        self.assertEqual(first.read("/b.bin"), b"data-b")
        first.close()

        second = self._client("lru2", cache_dir=cache_dir, capacity=2)
        self.assertEqual(second.cache_stats()["capacity"], 2)
        # Loading A from disk then B from disk fills capacity; C evicts A.
        self.assertEqual(second.read("/a.bin"), b"data-a")
        self.assertEqual(second.read("/b.bin"), b"data-b")
        a_reads = [e for e in self._ops("lru2") if e["op"] == "read"]
        self.assertEqual(a_reads[0]["detail"]["cache_source"], "disk")
        self.assertEqual(second.read("/a.bin"), b"data-a")  # touch A, B becomes LRU
        second.write("/c.bin", b"data-c")
        self.assertEqual(second.read("/c.bin"), b"data-c")
        self.assertEqual(second.cache_stats()["lru_evictions"], 1)
        b_meta, b_bin = self._cache_paths(cache_dir, infos["b"]["id"])
        self.assertFalse(os.path.exists(b_meta))
        self.assertFalse(os.path.exists(b_bin))

    def _ops(self, name: str) -> list[dict]:
        import json

        path = os.path.join(self.log_dir, f"ops-{name}.log")
        with open(path, "r", encoding="utf-8") as fh:
            return [json.loads(line) for line in fh if line.strip()]


if __name__ == "__main__":
    unittest.main()
