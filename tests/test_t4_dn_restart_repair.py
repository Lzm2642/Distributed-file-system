"""T4: DN1 restart reports its chunk inventory and missing replicas are repaired."""
from __future__ import annotations

import os
import unittest

from tests.fault_harness import FaultClusterTestCase


class T4DnRestartRepairTest(FaultClusterTestCase):
    def test_t4_dn1_restart_reports_chunks_and_repairs_replica(self) -> None:
        client = self._client("t4-client", chunk_size=1024)
        client.mkdir("/t4")                       # inode 2
        client.touch("/t4/degraded.bin")          # inode 3 -> primary dn2, secondary dn1
        client.write("/keep.bin", b"keep-existing-data")  # inode 4 -> stored on both DNs
        keep_chunk = client.stat("/keep.bin")["chunks"][0]
        self.assertEqual(set(keep_chunk["replicas"]), {"dn1", "dn2"})

        self._stop_server(self.dn1)
        self.assertTrue(
            self._wait_until(
                lambda: "dn1" in self._dn_status()["dead"], timeout=3.0
            )
        )
        payload = b"t4-degraded-payload-" * 35
        result = client.write("/t4/degraded.bin", payload)
        self.assertEqual(result["version"], 1)
        self.assertTrue(result["degraded"])
        self.assertEqual(result["degraded_chunks"], 1)

        degraded = client.stat("/t4/degraded.bin")["chunks"][0]
        self.assertEqual(degraded["replicas"], ["dn2"])
        self.assertEqual(degraded["pending_replicas"], ["dn1"])
        pending = self._mds().call("pending_repairs")
        self.assertEqual(pending["count"], 1)
        self.assertEqual(pending["repairs"][0]["chunk_id"], degraded["chunk_id"])
        self.assertEqual(client.read("/t4/degraded.bin"), payload)
        writes = [entry for entry in self._ops("t4-client") if entry["op"] == "write"]
        self.assertTrue(writes[-1]["detail"]["degraded"])
        self.assertEqual(writes[-1]["detail"]["pending_repairs"], 1)

        dn1_dir = os.path.join(self.root, "dn1")
        self.dn1 = self._start_dn("dn1", data_dir=dn1_dir)
        self.assertTrue(
            self._wait_until(
                lambda: "dn1" in self._dn_status()["alive"]
                and self._mds().call("pending_repairs")["count"] == 0,
                timeout=5.0,
            ),
            f"repair did not finish: status={self._dn_status()} "
            f"pending={self._mds().call('pending_repairs')}",
        )
        state = self._dn_status()["dns"]["dn1"]
        self.assertEqual(state["status"], "alive")
        self.assertFalse(state["needs_report"])
        self.assertIsNotNone(state["reported_at"])
        self.assertGreaterEqual(state["reported_count"], 1)
        self.assertEqual(self._mds().call("pending_repairs")["count"], 0)

        repaired = client.stat("/t4/degraded.bin")["chunks"][0]
        self.assertEqual(repaired["replicas"], ["dn2", "dn1"])
        self.assertNotIn("pending_replicas", repaired)
        entry = self._mds().call(
            "get_replicas", chunk_id=repaired["chunk_id"]
        )
        self.assertEqual(entry["replicas"], ["dn2", "dn1"])
        self.assertEqual(entry["pending_replicas"], [])
        self.assertEqual(entry["state"], "healthy")
        for server in (self.dn1, self.dn2):
            data, meta = server.store.get_chunk(repaired["chunk_id"])
            self.assertEqual(data, payload)
            self.assertEqual(meta["checksum"], repaired["checksum"])

        reader = self._client("t4-reader", chunk_size=1024)
        self.assertEqual(reader.read("/t4/degraded.bin"), payload)


if __name__ == "__main__":
    unittest.main()
