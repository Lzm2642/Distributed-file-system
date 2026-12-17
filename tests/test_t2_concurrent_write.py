"""T2: two clients concurrently write the same file (lease serialization)."""
from __future__ import annotations

import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from tests.fault_harness import FaultClusterTestCase


class T2ConcurrentWriteTest(FaultClusterTestCase):
    def test_t2_two_clients_concurrently_write_same_file(self) -> None:
        payload_a = b"t2-alpha-" * 40
        payload_b = b"t2-bravo-payload-" * 50
        client_a = self._client("t2-client-a", chunk_size=16)
        client_b = self._client("t2-client-b", chunk_size=16)
        barrier = threading.Barrier(2)

        def worker(client, payload: bytes) -> dict:
            barrier.wait(timeout=5.0)
            return client.write("/t2.bin", payload)

        with ThreadPoolExecutor(max_workers=2) as pool:
            future_a = pool.submit(worker, client_a, payload_a)
            future_b = pool.submit(worker, client_b, payload_b)
            result_a = future_a.result(timeout=20.0)
            result_b = future_b.result(timeout=20.0)

        self.assertEqual(
            sorted(int(item["version"]) for item in (result_a, result_b)),
            [1, 2],
        )
        winner_payload = (
            payload_a if int(result_a["version"]) == 2 else payload_b
        )
        self.assertEqual(client_a.stat("/t2.bin")["version"], 2)
        self.assertEqual(client_a.read("/t2.bin"), winner_payload)
        self.assertEqual(client_b.read("/t2.bin"), winner_payload)

        winner_chunks = (len(winner_payload) + 16 - 1) // 16
        total_chunks = (
            self.dn1.store.inventory()["count"]
            + self.dn2.store.inventory()["count"]
        )
        self.assertEqual(total_chunks, winner_chunks * 2)
        self.assertEqual(self._mds().call("list_leases")["count"], 0)
        self.assertEqual(self._mds().call("pending_repairs")["count"], 0)


if __name__ == "__main__":
    unittest.main()
