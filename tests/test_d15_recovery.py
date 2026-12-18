"""D15 tests: recovery loop for missing/corrupt replicas and MDS restart state."""
from __future__ import annotations

import os
import unittest

from src.common.errors import RemoteError
from tests.fault_harness import FaultClusterTestCase


class RecoveryLoopTest(FaultClusterTestCase):
    # --------------------------------------------------- corrupt read path T9
    def test_read_reports_corrupt_replica_and_mds_rebuilds_from_healthy_copy(self) -> None:
        writer = self._client("d15-writer", chunk_size=1024)
        payload = b"t9-important-data-" * 20
        writer.write("/t9.bin", payload)  # inode 2 -> replicas [dn1, dn2]
        info = writer.stat("/t9.bin")
        chunk = info["chunks"][0]
        self.assertEqual(chunk["replicas"], ["dn1", "dn2"])

        path = os.path.join(
            self.dn1.store.chunks_dir, chunk["chunk_id"] + ".dat"
        )
        with open(path, "wb") as fh:
            fh.write(b"tampered-bytes")
        self.assertFalse(self.dn1.store.verify_chunk(chunk["chunk_id"])["ok"])

        reader = self._client("d15-reader", chunk_size=1024)
        with self.assertLogs("mds.repair", level="INFO") as logs:
            data = reader.read("/t9.bin")
        self.assertEqual(data, payload)
        output = "\n".join(logs.output)
        self.assertIn("detected bad replica", output)
        self.assertIn("repaired chunk", output)

        repaired = self.dn1.store.verify_chunk(chunk["chunk_id"])
        self.assertTrue(repaired["ok"])
        self.assertEqual(repaired["actual"], chunk["checksum"])
        restored, meta = self.dn1.store.get_chunk(chunk["chunk_id"])
        self.assertEqual(restored, payload)
        self.assertEqual(meta["checksum"], chunk["checksum"])
        entry = self._mds().call("get_replicas", chunk_id=chunk["chunk_id"])
        self.assertEqual(entry["state"], "healthy")
        self.assertEqual(entry["replicas"], ["dn2", "dn1"])
        self.assertEqual(entry["pending_replicas"], [])

        history = self._mds().call("repair_history", limit=50)["events"]
        actions = [event["action"] for event in history]
        self.assertIn("detected_bad_replica", actions)
        self.assertIn("repaired", actions)
        repaired_event = [
            event for event in history if event["action"] == "repaired"
        ][-1]
        self.assertEqual(repaired_event["chunk_id"], chunk["chunk_id"])
        self.assertEqual(repaired_event["source"], "dn2")
        self.assertEqual(repaired_event["target"], "dn1")

        reader2 = self._client("d15-reader2", chunk_size=1024)
        self.assertEqual(reader2.read("/t9.bin"), payload)

    # ------------------------------------------------------------- scrub
    def test_scrub_repairs_missing_and_checksum_mismatched_replicas(self) -> None:
        writer = self._client("d15-scrub-writer", chunk_size=1024)
        missing_payload = b"missing-replica-payload" * 5
        corrupt_payload = b"corrupt-replica-payload" * 5
        writer.write("/missing.bin", missing_payload)
        writer.write("/corrupt.bin", corrupt_payload)
        missing_chunk = writer.stat("/missing.bin")["chunks"][0]
        corrupt_chunk = writer.stat("/corrupt.bin")["chunks"][0]

        missing_path = os.path.join(
            self.dn1.store.chunks_dir, missing_chunk["chunk_id"] + ".dat"
        )
        os.remove(missing_path)
        corrupt_path = os.path.join(
            self.dn2.store.chunks_dir, corrupt_chunk["chunk_id"] + ".dat"
        )
        with open(corrupt_path, "rb") as fh:
            original_bytes = fh.read()
        with open(corrupt_path, "wb") as fh:
            fh.write(b"X" + original_bytes[1:])  # same size, bad checksum

        with self.assertLogs("mds.repair", level="INFO") as logs:
            result = self._mds().call("repair_now")
        self.assertGreaterEqual(result["verified"], 4)
        detected = {
            (event["chunk_id"], event["dn_id"], event["reason"])
            for event in result["detected"]
        }
        self.assertIn(
            (missing_chunk["chunk_id"], "dn1", "missing"), detected
        )
        self.assertIn(
            (
                corrupt_chunk["chunk_id"],
                "dn2",
                "checksum_mismatch",
            ),
            detected,
        )
        repaired_before = {
            (item["chunk_id"], item["target"]) for item in result["repaired"]
        }
        self.assertIn((missing_chunk["chunk_id"], "dn1"), repaired_before)
        self.assertIn((corrupt_chunk["chunk_id"], "dn2"), repaired_before)
        self.assertEqual(result["pending_count"], 0)
        output = "\n".join(logs.output)
        self.assertIn("detected bad replica", output)
        self.assertIn("repaired chunk", output)

        for server in (self.dn1, self.dn2):
            self.assertTrue(
                server.store.verify_chunk(missing_chunk["chunk_id"])["ok"]
            )
            data, meta = server.store.get_chunk(missing_chunk["chunk_id"])
            self.assertEqual(data, missing_payload)
            self.assertEqual(meta["checksum"], missing_chunk["checksum"])
            self.assertTrue(
                server.store.verify_chunk(corrupt_chunk["chunk_id"])["ok"]
            )
            data2, meta2 = server.store.get_chunk(corrupt_chunk["chunk_id"])
            self.assertEqual(data2, corrupt_payload)
            self.assertEqual(meta2["checksum"], corrupt_chunk["checksum"])
        self.assertEqual(self._mds().call("pending_repairs")["count"], 0)
        for chunk_id in (missing_chunk["chunk_id"], corrupt_chunk["chunk_id"]):
            entry = self._mds().call("get_replicas", chunk_id=chunk_id)
            self.assertEqual(entry["state"], "healthy")
            self.assertEqual(len(entry["replicas"]), 2)

    # ------------------------------------------- restart report reconciliation
    def test_dn_restart_report_repairs_checksum_mismatched_replica(self) -> None:
        writer = self._client("d15-report-writer", chunk_size=1024)
        payload = b"report-corrupt-recovery-" * 10
        writer.write("/report.bin", payload)
        chunk = writer.stat("/report.bin")["chunks"][0]
        self.assertEqual(set(chunk["replicas"]), {"dn1", "dn2"})

        dn1_dir = os.path.join(self.root, "dn1")
        self._stop_server(self.dn1)
        path = os.path.join(
            dn1_dir, "chunks", chunk["chunk_id"] + ".dat"
        )
        with open(path, "rb") as fh:
            original = fh.read()
        tampered = bytes([original[0] ^ 0xFF]) + original[1:]
        with open(path, "wb") as fh:
            fh.write(tampered)
        self.dn1 = self._start_dn("dn1", data_dir=dn1_dir)
        self.assertTrue(
            self._wait_until(
                lambda: "dn1" in self._dn_status()["alive"]
                and self.dn1.store.verify_chunk(chunk["chunk_id"])["ok"]
                and self._mds().call("pending_repairs")["count"] == 0,
                timeout=5.0,
            ),
            f"restart report/repair failed: {self._dn_status()}",
        )
        repaired = self.dn1.store.verify_chunk(chunk["chunk_id"])
        self.assertTrue(repaired["ok"])
        self.assertEqual(repaired["actual"], chunk["checksum"])
        data, meta = self.dn1.store.get_chunk(chunk["chunk_id"])
        self.assertEqual(data, payload)
        self.assertEqual(meta["checksum"], chunk["checksum"])
        entry = self._mds().call("get_replicas", chunk_id=chunk["chunk_id"])
        self.assertEqual(entry["state"], "healthy")
        self.assertEqual(entry["pending_replicas"], [])
        history = self._mds().call("repair_history", limit=100)["events"]
        self.assertTrue(
            any(
                event["action"] == "detected_bad_replica"
                and event["reason"] == "checksum_mismatch"
                and event["dn_id"] == "dn1"
                for event in history
            ),
            history,
        )
        self.assertTrue(
            any(
                event["action"] == "repaired" and event["target"] == "dn1"
                for event in history
            ),
            history,
        )

    # --------------------------------------- MDS crash restart state recovery
    def test_mds_restart_restores_leases_and_pending_replica_table(self) -> None:
        client = self._client("d15-mds-client", chunk_size=1024)
        client.mkdir("/d15")                       # inode 2
        client.touch("/d15/f.bin")                 # inode 3 -> primary dn2, secondary dn1
        self._stop_server(self.dn1)
        self.assertTrue(
            self._wait_until(
                lambda: "dn1" in self._dn_status()["dead"], timeout=3.0
            )
        )
        payload = b"mds-restart-degraded-payload-" * 10
        result = client.write("/d15/f.bin", payload)
        self.assertTrue(result["degraded"])
        degraded = client.stat("/d15/f.bin")["chunks"][0]
        self.assertEqual(degraded["replicas"], ["dn2"])
        self.assertEqual(degraded["pending_replicas"], ["dn1"])
        self.assertEqual(self._mds().call("pending_repairs")["count"], 1)

        mds_before = self._mds()
        lease_file = mds_before.call("create", path="/lease.bin")
        lease = mds_before.call(
            "open", path="/lease.bin", mode="w", client_id="holder-1", ttl=30.0
        )["lease"]
        self.assertEqual(mds_before.call("list_leases")["count"], 1)

        self._restart_mds(crash=True)
        mds_after = self._mds()
        pending = mds_after.call("pending_repairs")
        self.assertEqual(pending["count"], 1)
        self.assertEqual(pending["repairs"][0]["chunk_id"], degraded["chunk_id"])
        self.assertEqual(pending["repairs"][0]["replicas"], ["dn2"])
        self.assertEqual(pending["repairs"][0]["pending_replicas"], ["dn1"])

        leases = mds_after.call("list_leases")
        self.assertEqual(leases["count"], 1)
        restored = leases["leases"][0]
        self.assertEqual(restored["lease_id"], lease["lease_id"])
        self.assertEqual(restored["owner"], "holder-1")
        self.assertEqual(restored["mode"], "w")
        self.assertEqual(restored["inode_id"], lease_file["id"])
        with self.assertRaises(RemoteError) as ctx:
            mds_after.call(
                "open", path="/lease.bin", mode="w", client_id="other", ttl=1.0
            )
        self.assertEqual(ctx.exception.code, "LEASE_BUSY")
        self.assertGreater(ctx.exception.details["retry_after"], 0.0)
        renewed = mds_after.call(
            "renew_lease", lease_id=lease["lease_id"], client_id="holder-1", ttl=5.0
        )
        self.assertEqual(renewed["lease_id"], lease["lease_id"])
        released = mds_after.call(
            "release_lease", lease_id=lease["lease_id"], client_id="holder-1"
        )
        self.assertTrue(released["released"])
        self.assertEqual(mds_after.call("list_leases")["count"], 0)

        dn1_dir = os.path.join(self.root, "dn1")
        self.dn1 = self._start_dn("dn1", data_dir=dn1_dir)
        self.assertTrue(
            self._wait_until(
                lambda: self._alive_dns() >= {"dn1", "dn2"}
                and self._mds().call("pending_repairs")["count"] == 0,
                timeout=6.0,
            ),
            "recovery after MDS restart failed: "
            f"status={self._dn_status()} pending={self._mds().call('pending_repairs')}",
        )
        repaired = mds_after.call("stat", path="/d15/f.bin")["chunks"][0]
        self.assertEqual(repaired["replicas"], ["dn2", "dn1"])
        self.assertNotIn("pending_replicas", repaired)
        entry = mds_after.call(
            "get_replicas", chunk_id=repaired["chunk_id"]
        )
        self.assertEqual(entry["state"], "healthy")
        for server in (self.dn1, self.dn2):
            data, meta = server.store.get_chunk(repaired["chunk_id"])
            self.assertEqual(data, payload)
            self.assertEqual(meta["checksum"], repaired["checksum"])
        reader = self._client("d15-mds-reader", chunk_size=1024)
        self.assertEqual(reader.read("/d15/f.bin"), payload)


if __name__ == "__main__":
    unittest.main()
