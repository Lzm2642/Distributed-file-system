"""D19 bonus: checksum-detected bad replica is rebuilt from a healthy copy."""
from __future__ import annotations

import os
import unittest

from tests.fault_harness import FaultClusterTestCase


class ChecksumRepairBonusTest(FaultClusterTestCase):
    def test_checksum_mismatch_triggers_rebuild_from_healthy_replica(self) -> None:
        writer = self._client("bonus-checksum-writer", chunk_size=1024)
        payload = b"bonus-checksum-repair-" * 20
        writer.write("/bonus-repair.bin", payload)
        chunk = writer.stat("/bonus-repair.bin")["chunks"][0]
        self.assertEqual(chunk["replicas"], ["dn1", "dn2"])

        path = os.path.join(
            self.dn1.store.chunks_dir, chunk["chunk_id"] + ".dat"
        )
        with open(path, "rb") as fh:
            original = fh.read()
        with open(path, "wb") as fh:
            fh.write(bytes([original[0] ^ 0xFF]) + original[1:])
        self.assertFalse(self.dn1.store.verify_chunk(chunk["chunk_id"])["ok"])

        result = self._mds().call("repair_now")
        self.assertTrue(
            any(
                item["chunk_id"] == chunk["chunk_id"]
                and item["dn_id"] == "dn1"
                and item["reason"] == "checksum_mismatch"
                for item in result["detected"]
            ),
            result,
        )
        self.assertTrue(
            any(
                item["chunk_id"] == chunk["chunk_id"]
                and item["source"] == "dn2"
                and item["target"] == "dn1"
                for item in result["repaired"]
            ),
            result,
        )
        repaired = self.dn1.store.verify_chunk(chunk["chunk_id"])
        self.assertTrue(repaired["ok"])
        self.assertEqual(repaired["actual"], chunk["checksum"])
        data, meta = self.dn1.store.get_chunk(chunk["chunk_id"])
        self.assertEqual(data, payload)
        self.assertEqual(meta["checksum"], chunk["checksum"])
        entry = self._mds().call("get_replicas", chunk_id=chunk["chunk_id"])
        self.assertEqual(entry["state"], "healthy")
        self.assertEqual(entry["replicas"], ["dn2", "dn1"])
        history = self._mds().call("repair_history", limit=20)["events"]
        actions = [event["action"] for event in history]
        self.assertIn("detected_bad_replica", actions)
        self.assertIn("repaired", actions)


if __name__ == "__main__":
    unittest.main()
