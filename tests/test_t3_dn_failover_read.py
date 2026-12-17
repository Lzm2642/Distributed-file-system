"""T3: kill DN1 and verify a client read still succeeds from DN2."""
from __future__ import annotations

import unittest

from tests.fault_harness import FaultClusterTestCase


class T3DnFailoverReadTest(FaultClusterTestCase):
    def test_t3_read_succeeds_after_dn1_is_killed(self) -> None:
        payload = b"t3-failover-payload-" * 40
        writer = self._client("t3-writer", chunk_size=32)
        writer.write("/t3.bin", payload)
        writer.close()

        before = self._client("t3-stat").stat("/t3.bin")
        self.assertTrue(before["chunks"])
        for chunk in before["chunks"]:
            self.assertEqual(set(chunk["replicas"]), {"dn1", "dn2"})

        self._stop_server(self.dn1)
        self.assertTrue(
            self._wait_until(
                lambda: "dn1" in self._dn_status()["dead"], timeout=3.0
            ),
            f"heartbeat monitor did not mark dn1 dead: {self._dn_status()}",
        )
        status = self._dn_status()
        self.assertEqual(status["dns"]["dn1"]["status"], "dead")
        self.assertEqual(status["dns"]["dn1"]["misses"], self.heartbeat_miss_limit)
        self.assertEqual(status["dns"]["dn2"]["status"], "alive")
        self.assertIn("dn2", status["alive"])

        reader = self._client("t3-reader", chunk_size=32)
        data = reader.read("/t3.bin")
        self.assertEqual(data, payload)
        reads = [entry for entry in self._ops("t3-reader") if entry["op"] == "read"]
        self.assertEqual(reads[-1]["result"], "OK")
        self.assertEqual(reads[-1]["ver"], 1)
        self.assertEqual(reads[-1]["detail"]["cache"], "miss")


if __name__ == "__main__":
    unittest.main()
