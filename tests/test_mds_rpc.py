"""End-to-end RPC tests for the D2-D3 metadata server."""
from __future__ import annotations

import os
import tempfile
import unittest

from src.common.errors import RemoteError
from src.mds.server import build_server
from src.rpc.client import RPCClient


class MetadataServerRPCTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.data_dir = os.path.join(self.tmp.name, "mds")

    def _start_server(self):
        server = build_server("127.0.0.1", 0, data_dir=self.data_dir)
        server.start()
        return server

    def _client(self, server) -> RPCClient:
        client = RPCClient("mds-test", "127.0.0.1", server.port, timeout=5.0)
        self.addCleanup(client.close)
        return client

    def test_operations_over_rpc(self) -> None:
        server = self._start_server()
        self.addCleanup(server.stop)
        self.addCleanup(server.store.close)
        client = self._client(server)

        self.assertEqual(client.call("ping")["role"], "mds")
        self.assertEqual(client.call("mkdir", path="/proj")["kind"], "dir")
        self.assertEqual(client.call("create", path="/proj/a.txt")["kind"], "file")
        stat = client.call("stat", path="/proj/a.txt")
        self.assertEqual(stat["size"], 0)
        listing = client.call("list", path="/proj")
        self.assertEqual([entry["name"] for entry in listing["entries"]], ["a.txt"])

        client.call("delete", path="/proj/a.txt")
        with self.assertRaises(RemoteError) as ctx:
            client.call("stat", path="/proj/a.txt")
        self.assertEqual(ctx.exception.code, "NotFoundError")

    def test_metadata_survives_server_restart(self) -> None:
        server1 = self._start_server()
        client = self._client(server1)
        client.call("mkdir", path="/proj")
        client.call("create", path="/proj/report.md")
        client.call("checkpoint")
        client.close()
        server1.stop()
        server1.store.close()

        server2 = self._start_server()
        self.addCleanup(server2.stop)
        self.addCleanup(server2.store.close)
        client2 = self._client(server2)

        stat = client2.call("stat", path="/proj/report.md")
        self.assertEqual(stat["kind"], "file")
        names = [e["name"] for e in client2.call("list", path="/")["entries"]]
        self.assertEqual(names, ["proj"])
        self.assertGreaterEqual(client2.call("ping")["seq"], 2)

    def test_metadata_survives_restart_without_checkpoint(self) -> None:
        server1 = self._start_server()
        client = self._client(server1)
        client.call("create", path="/crash.bin")
        client.close()
        server1.stop()
        # Simulate a crash: WAL only, no checkpoint on shutdown.
        server1.store.simulate_crash()

        server2 = self._start_server()
        self.addCleanup(server2.stop)
        self.addCleanup(server2.store.close)
        client2 = self._client(server2)
        self.assertEqual(client2.call("stat", path="/crash.bin")["kind"], "file")

    def test_invalid_path_maps_to_remote_error(self) -> None:
        server = self._start_server()
        self.addCleanup(server.stop)
        self.addCleanup(server.store.close)
        client = self._client(server)

        with self.assertRaises(RemoteError) as ctx:
            client.call("mkdir", path="not-absolute")
        self.assertEqual(ctx.exception.code, "InvalidPathError")

        client.call("create", path="/f")
        with self.assertRaises(RemoteError) as ctx:
            client.call("create", path="/f")
        self.assertEqual(ctx.exception.code, "AlreadyExistsError")

    def test_concurrent_clients_share_namespace(self) -> None:
        server = self._start_server()
        self.addCleanup(server.stop)
        self.addCleanup(server.store.close)
        client = self._client(server)
        client.call("mkdir", path="/shared")

        from concurrent.futures import ThreadPoolExecutor

        def worker(index: int) -> None:
            worker_client = RPCClient(
                f"c{index}", "127.0.0.1", server.port, timeout=5.0
            )
            try:
                worker_client.call("create", path=f"/shared/f{index}")
            finally:
                worker_client.close()

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(worker, range(4)))

        names = sorted(
            e["name"] for e in client.call("list", path="/shared")["entries"]
        )
        self.assertEqual(names, ["f0", "f1", "f2", "f3"])


if __name__ == "__main__":
    unittest.main()
