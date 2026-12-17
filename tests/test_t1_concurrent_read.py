"""T1: two clients concurrently read the same file."""
from __future__ import annotations

import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from tests.fault_harness import FaultClusterTestCase


class T1ConcurrentReadTest(FaultClusterTestCase):
    def test_t1_two_clients_concurrently_read_same_file(self) -> None:
        payload = bytes(range(256)) * 2 + b"T1-tail"
        writer = self._client("t1-writer", chunk_size=64)
        writer.write("/t1.bin", payload)
        writer.close()

        client_a = self._client("t1-client-a", chunk_size=64)
        client_b = self._client("t1-client-b", chunk_size=64)
        barrier = threading.Barrier(2)

        def worker(client) -> bytes:
            barrier.wait(timeout=5.0)
            return client.read("/t1.bin")

        with ThreadPoolExecutor(max_workers=2) as pool:
            future_a = pool.submit(worker, client_a)
            future_b = pool.submit(worker, client_b)
            data_a = future_a.result(timeout=10.0)
            data_b = future_b.result(timeout=10.0)

        self.assertEqual(data_a, payload)
        self.assertEqual(data_b, payload)
        self.assertEqual(self._mds().call("list_leases")["count"], 0)
        for name in ("t1-client-a", "t1-client-b"):
            reads = [entry for entry in self._ops(name) if entry["op"] == "read"]
            self.assertEqual(len(reads), 1)
            self.assertEqual(reads[0]["result"], "OK")
            self.assertEqual(reads[0]["ver"], 1)
            self.assertEqual(reads[0]["detail"]["cache"], "miss")


if __name__ == "__main__":
    unittest.main()
