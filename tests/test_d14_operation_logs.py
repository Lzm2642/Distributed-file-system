"""D14: operation-log detail fields are complete for every basic operation."""
from __future__ import annotations

import json
import os
import tempfile
import unittest

from src.client.fs import DFSClient
from src.dn.server import build_server as build_dn
from src.mds.server import build_server as build_mds


class OperationLogFieldsTest(unittest.TestCase):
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

    def _client(self, name: str) -> DFSClient:
        client = DFSClient(
            host="127.0.0.1",
            mds_port=self.mds.port,
            dn_ports={"dn1": self.dn1.port, "dn2": self.dn2.port},
            client_name=name,
            log_dir=self.log_dir,
            chunk_size=64,
            cache_dir=os.path.join(self.root, "cache", name),
        )
        self.addCleanup(client.close)
        return client

    def _ops(self, name: str) -> list[dict]:
        path = os.path.join(self.log_dir, f"ops-{name}.log")
        with open(path, "r", encoding="utf-8") as fh:
            return [json.loads(line) for line in fh if line.strip()]

    def test_d14_operation_log_details_are_complete(self) -> None:
        client = self._client("d14log")
        payload = b"hello-d14-" * 10  # 100 bytes -> 2 chunks x 2 replicas
        mkdir = client.mkdir("/d")
        first = client.touch("/d/a.txt")
        second = client.touch("/d/a.txt")
        written = client.write("/d/a.txt", payload)
        self.assertEqual(client.read("/d/a.txt"), payload)
        self.assertEqual(client.read("/d/a.txt"), payload)
        client.stat("/d/a.txt")
        client.ls("/d")
        client.rm("/d/a.txt")
        client.rm("/d")

        entries = self._ops("d14log")
        self.assertEqual(
            [entry["op"] for entry in entries],
            ["mkdir", "touch", "touch", "write", "read", "read", "stat", "ls", "rm", "rm"],
        )
        required = {"ts", "pid", "op", "file", "ver", "result"}
        for entry in entries:
            self.assertTrue(required.issubset(entry), entry)
            self.assertEqual(entry["pid"], os.getpid())
            self.assertEqual(entry["result"], "OK")

        self.assertEqual(entries[0]["detail"]["inode"], mkdir["id"])
        self.assertEqual(entries[0]["detail"]["mode"], mkdir["mode"])
        self.assertEqual(entries[1]["detail"]["inode"], first["id"])
        self.assertTrue(entries[1]["detail"]["created"])
        self.assertFalse(entries[2]["detail"]["created"])
        self.assertEqual(entries[2]["detail"]["inode"], first["id"])

        write = entries[3]
        self.assertEqual(write["ver"], 1)
        self.assertEqual(write["detail"]["inode"], written["id"])
        self.assertTrue(write["detail"]["lease_id"])
        self.assertEqual(write["detail"]["bytes"], len(payload))
        self.assertEqual(write["detail"]["chunks"], 2)
        self.assertEqual(write["detail"]["replicas"], 2)
        self.assertFalse(write["detail"]["degraded"])
        self.assertEqual(write["detail"]["pending_repairs"], 0)
        self.assertGreaterEqual(write["detail"]["notified"], 1)
        self.assertEqual(write["detail"]["invalidation_failed"], 0)

        miss, hit = entries[4]["detail"], entries[5]["detail"]
        self.assertEqual(miss["inode"], written["id"])
        self.assertEqual(miss["chunks"], 2)
        self.assertEqual(miss["cache"], "miss")
        self.assertEqual(miss["cache_source"], "dn")
        self.assertEqual(miss["cache_reason"], "cold")
        self.assertEqual(miss["cache_hits"], 0)
        self.assertEqual(miss["cache_misses"], 1)
        self.assertEqual(miss["cache_hit_rate"], 0.0)
        self.assertEqual(miss["cache_memory_hits"], 0)
        self.assertEqual(miss["cache_disk_hits"], 0)
        self.assertEqual(miss["cache_stores"], 1)
        self.assertEqual(hit["cache"], "hit")
        self.assertEqual(hit["cache_source"], "memory")
        self.assertEqual(hit["cache_hits"], 1)
        self.assertEqual(hit["cache_misses"], 1)
        self.assertEqual(hit["cache_hit_rate"], 0.5)
        self.assertEqual(hit["cache_memory_hits"], 1)
        self.assertEqual(hit["cache_disk_hits"], 0)
        self.assertEqual(hit["cache_stores"], 1)

        stat = entries[6]["detail"]
        self.assertEqual(stat["inode"], written["id"])
        self.assertEqual(stat["kind"], "file")
        self.assertEqual(stat["size"], len(payload))
        self.assertEqual(entries[7]["detail"]["entries"], 1)

        rm_file = entries[8]["detail"]
        self.assertEqual(rm_file["inode"], written["id"])
        self.assertEqual(rm_file["kind"], "file")
        self.assertEqual(rm_file["chunks"], 2)
        self.assertEqual(rm_file["chunk_copies"], 4)
        self.assertGreaterEqual(rm_file["notified"], 1)
        self.assertEqual(rm_file["invalidation_failed"], 0)
        rm_dir = entries[9]["detail"]
        self.assertEqual(rm_dir["inode"], mkdir["id"])
        self.assertEqual(rm_dir["kind"], "dir")
        self.assertEqual(rm_dir["chunks"], 0)
        self.assertEqual(rm_dir["chunk_copies"], 0)


if __name__ == "__main__":
    unittest.main()
