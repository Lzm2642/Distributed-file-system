"""D11 tests: memory + disk cache under cache/<ver>/, version validation via
open, MDS push invalidation, TTL fallback, hit-rate logging and T1 reads."""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from src.client.fs import DFSClient
from src.common.errors import RemoteError
from src.dn.server import build_server as build_dn
from src.mds.server import build_server as build_mds
from src.rpc.client import RPCClient


class ClientCacheTest(unittest.TestCase):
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

    def _rpc_mds(self) -> RPCClient:
        client = RPCClient("cache-test", "127.0.0.1", self.mds.port, timeout=5.0)
        self.addCleanup(client.close)
        return client

    def _client(self, name: str, **kwargs) -> DFSClient:
        client = DFSClient(
            host="127.0.0.1",
            mds_port=self.mds.port,
            dn_ports={"dn1": self.dn1.port, "dn2": self.dn2.port},
            client_name=name,
            log_dir=self.log_dir,
            chunk_size=kwargs.pop("chunk_size", 64),
            cache_dir=kwargs.pop("cache_dir", os.path.join(self.root, "cache", name)),
            **kwargs,
        )
        self.addCleanup(client.close)
        return client

    def _ops(self, name: str) -> list[dict]:
        path = os.path.join(self.log_dir, f"ops-{name}.log")
        with open(path, "r", encoding="utf-8") as fh:
            return [json.loads(line) for line in fh if line.strip()]

    @staticmethod
    def _cache_paths(cache_dir: str, version: int, inode_id: int) -> tuple[str, str]:
        base = os.path.join(cache_dir, f"v{version}", f"inode-{inode_id}")
        return base + ".json", base + ".bin"

    # ------------------------------------------------------------ basic cache
    def test_miss_then_memory_hit_then_disk_hit_with_layout_and_logs(self) -> None:
        cache_dir = os.path.join(self.root, "cacheA")
        client = self._client("cacheA", cache_dir=cache_dir)
        payload = b"cache-me-" * 50
        client.write("/cached.bin", payload)
        info = client.stat("/cached.bin")

        self.assertEqual(client.read("/cached.bin"), payload)
        meta_path, bin_path = self._cache_paths(
            cache_dir, info["version"], info["id"]
        )
        self.assertTrue(os.path.exists(meta_path))
        self.assertTrue(os.path.exists(bin_path))
        with open(meta_path, "r", encoding="utf-8") as fh:
            meta = json.load(fh)
        self.assertEqual(meta["path"], "/cached.bin")
        self.assertEqual(meta["inode_id"], info["id"])
        self.assertEqual(meta["version"], 1)
        self.assertEqual(meta["size"], len(payload))
        self.assertEqual(meta["checksum"], hashlib.sha256(payload).hexdigest())
        self.assertGreater(meta["cached_at"], 0)

        self.assertEqual(client.read("/cached.bin"), payload)
        reads = [entry for entry in self._ops("cacheA") if entry["op"] == "read"]
        self.assertEqual(len(reads), 2)
        first, second = reads[0]["detail"], reads[1]["detail"]
        self.assertEqual(first["cache"], "miss")
        self.assertEqual(first["cache_source"], "dn")
        self.assertEqual(first["cache_reason"], "cold")
        self.assertEqual(first["cache_hits"], 0)
        self.assertEqual(first["cache_misses"], 1)
        self.assertEqual(first["cache_hit_rate"], 0.0)
        self.assertEqual(second["cache"], "hit")
        self.assertEqual(second["cache_source"], "memory")
        self.assertEqual(second["cache_hits"], 1)
        self.assertEqual(second["cache_misses"], 1)
        self.assertEqual(second["cache_hit_rate"], 0.5)

        stats = client.cache_stats()
        self.assertEqual(stats["hits"], 1)
        self.assertEqual(stats["misses"], 1)
        self.assertEqual(stats["memory_hits"], 1)
        self.assertEqual(stats["disk_hits"], 0)
        self.assertEqual(stats["stores"], 1)
        self.assertEqual(stats["disk_stores"], 1)
        self.assertEqual(stats["memory_entries"], 1)
        self.assertEqual(stats["hit_rate"], 0.5)
        client.close()

        reopened = self._client("cacheA2", cache_dir=cache_dir)
        self.assertEqual(reopened.read("/cached.bin"), payload)
        reads2 = [entry for entry in self._ops("cacheA2") if entry["op"] == "read"]
        detail = reads2[0]["detail"]
        self.assertEqual(detail["cache"], "hit")
        self.assertEqual(detail["cache_source"], "disk")
        stats2 = reopened.cache_stats()
        self.assertEqual(stats2["hits"], 1)
        self.assertEqual(stats2["disk_hits"], 1)
        self.assertEqual(stats2["misses"], 0)

    def test_write_push_invalidation_evicts_reader_memory_and_disk(self) -> None:
        cache_a = os.path.join(self.root, "cacheA")
        cache_b = os.path.join(self.root, "cacheB")
        reader = self._client("readerA", cache_dir=cache_a)
        writer = self._client("writerB", cache_dir=cache_b)
        writer.write("/shared.txt", b"version-one")
        self.assertEqual(reader.read("/shared.txt"), b"version-one")
        self.assertEqual(reader.read("/shared.txt"), b"version-one")
        info = reader.stat("/shared.txt")
        meta_path, bin_path = self._cache_paths(cache_a, info["version"], info["id"])
        self.assertTrue(os.path.exists(meta_path))
        self.assertTrue(os.path.exists(bin_path))

        result = writer.write("/shared.txt", b"version-two-is-longer")
        invalidations = result["invalidations"]
        notified = {item["client_id"] for item in invalidations["notified"]}
        self.assertIn(reader.client_id, notified)
        self.assertIn(writer.client_id, notified)
        self.assertEqual(invalidations["failed"], [])

        stats = reader.cache_stats()
        self.assertGreaterEqual(stats["invalidations"], 1)
        self.assertEqual(stats["memory_entries"], 0)
        self.assertFalse(os.path.exists(meta_path))
        self.assertFalse(os.path.exists(bin_path))

        self.assertEqual(reader.read("/shared.txt"), b"version-two-is-longer")
        reads = [entry for entry in self._ops("readerA") if entry["op"] == "read"]
        last = reads[-1]["detail"]
        self.assertEqual(last["cache"], "miss")
        self.assertEqual(last["cache_source"], "dn")
        self.assertEqual(last["cache_reason"], "cold")
        self.assertEqual(last["cache_hits"], 1)
        self.assertEqual(last["cache_misses"], 2)
        self.assertAlmostEqual(last["cache_hit_rate"], 1 / 3, places=3)

        info2 = reader.stat("/shared.txt")
        meta2, bin2 = self._cache_paths(cache_a, info2["version"], info2["id"])
        self.assertTrue(os.path.exists(meta2))
        self.assertTrue(os.path.exists(bin2))

    def test_version_check_evicts_stale_cache_when_push_is_disabled(self) -> None:
        cache_a = os.path.join(self.root, "cacheA")
        cache_b = os.path.join(self.root, "cacheB")
        reader = self._client("nopushA", cache_dir=cache_a, register_push=False)
        writer = self._client("pushB", cache_dir=cache_b)
        writer.write("/stale.txt", b"old-data")
        self.assertEqual(reader.read("/stale.txt"), b"old-data")
        self.assertEqual(reader.read("/stale.txt"), b"old-data")
        info = reader.stat("/stale.txt")
        old_meta, old_bin = self._cache_paths(cache_a, info["version"], info["id"])
        self.assertTrue(os.path.exists(old_meta))

        writer.write("/stale.txt", b"new-data")
        self.assertEqual(reader.cache_stats()["invalidations"], 0)
        self.assertEqual(reader.cache_stats()["memory_entries"], 1)

        self.assertEqual(reader.read("/stale.txt"), b"new-data")
        stats = reader.cache_stats()
        self.assertGreaterEqual(stats["evictions"], 1)
        self.assertGreaterEqual(stats["misses"], 1)
        reads = [entry for entry in self._ops("nopushA") if entry["op"] == "read"]
        last = reads[-1]["detail"]
        self.assertEqual(last["cache"], "miss")
        self.assertEqual(last["cache_reason"], "version_mismatch")

        self.assertFalse(os.path.exists(old_meta))
        self.assertFalse(os.path.exists(old_bin))
        new_meta, new_bin = self._cache_paths(cache_a, 2, info["id"])
        self.assertTrue(os.path.exists(new_meta))
        self.assertTrue(os.path.exists(new_bin))

    def test_ttl_expiry_falls_back_to_dn_and_refreshes_entry(self) -> None:
        cache_dir = os.path.join(self.root, "cacheA")
        writer = self._client("ttlWriter")
        writer.write("/ttl.txt", b"ttl-data")
        reader = self._client("ttlReader", cache_dir=cache_dir, cache_ttl=0.2)
        self.assertEqual(reader.read("/ttl.txt"), b"ttl-data")
        self.assertEqual(reader.read("/ttl.txt"), b"ttl-data")
        info = reader.stat("/ttl.txt")
        meta_path, bin_path = self._cache_paths(cache_dir, info["version"], info["id"])

        time.sleep(0.3)
        self.assertEqual(reader.read("/ttl.txt"), b"ttl-data")
        stats = reader.cache_stats()
        self.assertEqual(stats["ttl_evictions"], 1)
        self.assertEqual(stats["memory_hits"], 1)
        self.assertEqual(stats["misses"], 2)
        self.assertGreaterEqual(stats["stores"], 2)
        reads = [entry for entry in self._ops("ttlReader") if entry["op"] == "read"]
        expired = reads[-1]["detail"]
        self.assertEqual(expired["cache"], "miss")
        self.assertEqual(expired["cache_reason"], "ttl_expired")
        self.assertEqual(expired["cache_hits"], 1)
        self.assertEqual(expired["cache_misses"], 2)
        self.assertTrue(os.path.exists(meta_path))
        self.assertTrue(os.path.exists(bin_path))

        self.assertEqual(reader.read("/ttl.txt"), b"ttl-data")
        self.assertEqual(reader.cache_stats()["memory_hits"], 2)

    def test_restart_reuses_disk_cache_then_version_check_misses(self) -> None:
        cache_dir = os.path.join(self.root, "cacheRestart")
        writer = self._client("restartB")
        writer.write("/r.txt", b"r-v1")
        first = self._client("restartA", cache_dir=cache_dir)
        self.assertEqual(first.read("/r.txt"), b"r-v1")
        first.close()

        second = self._client("restartA2", cache_dir=cache_dir)
        self.assertEqual(second.read("/r.txt"), b"r-v1")
        second.close()
        writer.write("/r.txt", b"r-v2")

        third = self._client("restartA3", cache_dir=cache_dir)
        self.assertEqual(third.read("/r.txt"), b"r-v2")
        reads = [entry for entry in self._ops("restartA3") if entry["op"] == "read"]
        self.assertEqual(reads[0]["detail"]["cache"], "miss")
        self.assertEqual(reads[0]["detail"]["cache_source"], "dn")
        self.assertEqual(reads[0]["detail"]["cache_reason"], "version_mismatch")
        info = third.stat("/r.txt")
        self.assertEqual(info["version"], 2)
        old_meta, _ = self._cache_paths(cache_dir, 1, info["id"])
        new_meta, _ = self._cache_paths(cache_dir, 2, info["id"])
        self.assertFalse(os.path.exists(old_meta))
        self.assertTrue(os.path.exists(new_meta))

    def test_delete_push_invalidates_cache(self) -> None:
        cache_a = os.path.join(self.root, "cacheA")
        reader = self._client("delReader", cache_dir=cache_a)
        remover = self._client("delRemover")
        remover.write("/gone.txt", b"soon-gone")
        self.assertEqual(reader.read("/gone.txt"), b"soon-gone")
        self.assertEqual(reader.read("/gone.txt"), b"soon-gone")
        info = reader.stat("/gone.txt")
        meta_path, bin_path = self._cache_paths(cache_a, info["version"], info["id"])
        self.assertTrue(os.path.exists(meta_path))

        result = remover.rm("/gone.txt")
        notified = {item["client_id"] for item in result["invalidations"]["notified"]}
        self.assertIn(reader.client_id, notified)
        self.assertEqual(reader.cache_stats()["memory_entries"], 0)
        self.assertFalse(os.path.exists(meta_path))
        self.assertFalse(os.path.exists(bin_path))

        with self.assertRaises(RemoteError) as ctx:
            reader.read("/gone.txt")
        self.assertEqual(ctx.exception.code, "NotFoundError")
        last = self._ops("delReader")[-1]
        self.assertEqual(last["op"], "read")
        self.assertTrue(last["result"].startswith("ERROR:NotFoundError"))

    def test_corrupted_disk_entry_is_discarded_and_refetched(self) -> None:
        cache_dir = os.path.join(self.root, "cacheCorrupt")
        writer = self._client("corruptWriter")
        writer.write("/corrupt.bin", b"genuine-bytes" * 20)
        first = self._client("corruptA", cache_dir=cache_dir)
        self.assertEqual(first.read("/corrupt.bin"), b"genuine-bytes" * 20)
        info = first.stat("/corrupt.bin")
        first.close()

        meta_path, bin_path = self._cache_paths(cache_dir, info["version"], info["id"])
        with open(bin_path, "wb") as fh:
            fh.write(b"tampered-cache")
        reopened = self._client("corruptA2", cache_dir=cache_dir)
        self.assertEqual(reopened.read("/corrupt.bin"), b"genuine-bytes" * 20)
        reads = [entry for entry in self._ops("corruptA2") if entry["op"] == "read"]
        self.assertEqual(reads[0]["detail"]["cache"], "miss")
        self.assertEqual(reads[0]["detail"]["cache_reason"], "corrupt_cache")
        self.assertGreaterEqual(reopened.cache_stats()["evictions"], 1)
        self.assertTrue(os.path.exists(meta_path))
        self.assertTrue(os.path.exists(bin_path))
        self.assertEqual(reopened.read("/corrupt.bin"), b"genuine-bytes" * 20)

    # -------------------------------------------------------------- T1 reads
    def test_two_clients_concurrent_reads_both_succeed(self) -> None:
        payload = bytes(range(256)) + b"t1-tail"
        writer = self._client("t1Writer", chunk_size=64)
        writer.write("/t1.bin", payload)
        writer.close()
        client_a = self._client("t1A", chunk_size=64)
        client_b = self._client("t1B", chunk_size=64)
        barrier = threading.Barrier(2)

        def worker(client: DFSClient) -> bytes:
            barrier.wait(timeout=5.0)
            return client.read("/t1.bin")

        with ThreadPoolExecutor(max_workers=2) as pool:
            future_a = pool.submit(worker, client_a)
            future_b = pool.submit(worker, client_b)
            data_a = future_a.result(timeout=10.0)
            data_b = future_b.result(timeout=10.0)

        self.assertEqual(data_a, payload)
        self.assertEqual(data_b, payload)
        self.assertEqual(self._rpc_mds().call("list_leases")["count"], 0)
        for name in ("t1A", "t1B"):
            reads = [entry for entry in self._ops(name) if entry["op"] == "read"]
            self.assertEqual(reads[0]["detail"]["cache"], "miss")
            self.assertEqual(reads[0]["ver"], 1)
            self.assertEqual(reads[0]["detail"]["cache_reason"], "cold")


if __name__ == "__main__":
    unittest.main()
