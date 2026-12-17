"""D10 tests: read/write leases, LEASE_BUSY + retry_after, renew/expiry,
commit_write validation and serialized concurrent writes."""
from __future__ import annotations

import os
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from src.client.fs import DFSClient
from src.common.errors import RPCError, RemoteError
from src.dn.server import build_server as build_dn
from src.mds.server import build_server as build_mds
from src.rpc.client import RPCClient


class LeaseRPCTest(unittest.TestCase):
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
        client = RPCClient("lease-test", "127.0.0.1", self.mds.port, timeout=5.0)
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

    # --------------------------------------------------------------- shared
    def test_read_leases_share_and_writer_receives_lease_busy(self) -> None:
        mds = self._rpc_mds()
        created = mds.call("create", path="/f")
        inode = created["id"]

        r1 = mds.call("open", path="/f", mode="r", client_id="reader-1")
        r2 = mds.call("open", path="/f", mode="r", client_id="reader-2")
        self.assertEqual(r1["lease"]["mode"], "r")
        self.assertEqual(r2["lease"]["mode"], "r")
        self.assertEqual(r1["version"], 0)
        self.assertEqual(r1["inode"]["id"], inode)
        self.assertEqual(mds.call("list_leases", inode_id=inode)["count"], 2)

        with self.assertRaises(RemoteError) as ctx:
            mds.call("open", path="/f", mode="w", client_id="writer-1")
        self.assertEqual(ctx.exception.code, "LEASE_BUSY")
        details = ctx.exception.details
        self.assertEqual(details["inode_id"], inode)
        self.assertGreater(details["retry_after"], 0.0)
        self.assertEqual(
            {holder["owner"] for holder in details["holders"]},
            {"reader-1", "reader-2"},
        )

        mds.call(
            "release_lease", lease_id=r1["lease"]["lease_id"], client_id="reader-1"
        )
        with self.assertRaises(RemoteError) as ctx:
            mds.call("open", path="/f", mode="w", client_id="writer-1")
        self.assertEqual(ctx.exception.code, "LEASE_BUSY")

        mds.call(
            "release_lease", lease_id=r2["lease"]["lease_id"], client_id="reader-2"
        )
        writer = mds.call("open", path="/f", mode="w", client_id="writer-1")
        self.assertEqual(writer["lease"]["mode"], "w")
        self.assertEqual(writer["lease"]["owner"], "writer-1")

        with self.assertRaises(RemoteError) as ctx:
            mds.call("open", path="/f", mode="r", client_id="reader-3")
        self.assertEqual(ctx.exception.code, "LEASE_BUSY")

        released = mds.call(
            "release_lease",
            lease_id=writer["lease"]["lease_id"],
            client_id="writer-1",
        )
        self.assertTrue(released["released"])
        self.assertEqual(mds.call("list_leases")["count"], 0)

    def test_renew_extends_deadline_and_expiry_frees_the_file(self) -> None:
        mds = self._rpc_mds()
        created = mds.call("create", path="/exp")
        lease = mds.call(
            "open", path="/exp", mode="w", client_id="slow", ttl=0.4
        )["lease"]
        self.assertLessEqual(lease["expires_in"], 0.45)

        with self.assertRaises(RemoteError) as ctx:
            mds.call("open", path="/exp", mode="w", client_id="fast")
        self.assertEqual(ctx.exception.code, "LEASE_BUSY")
        self.assertLessEqual(ctx.exception.details["retry_after"], 0.45)

        time.sleep(0.25)
        renewed = mds.call(
            "renew_lease",
            lease_id=lease["lease_id"],
            client_id="slow",
            ttl=0.4,
        )
        self.assertGreater(renewed["expires_in"], 0.25)
        time.sleep(0.25)  # past the original 0.4s deadline, inside the renewal
        with self.assertRaises(RemoteError) as ctx:
            mds.call("open", path="/exp", mode="w", client_id="fast")
        self.assertEqual(ctx.exception.code, "LEASE_BUSY")
        self.assertEqual(
            mds.call("list_leases", inode_id=created["id"])["count"], 1
        )

        time.sleep(0.35)  # past the renewed deadline
        with self.assertRaises(RemoteError) as ctx:
            mds.call("renew_lease", lease_id=lease["lease_id"], client_id="slow")
        self.assertEqual(ctx.exception.code, "LeaseNotFoundError")

        new_lease = mds.call("open", path="/exp", mode="w", client_id="fast")
        self.assertEqual(new_lease["lease"]["mode"], "w")
        mds.call(
            "release_lease",
            lease_id=new_lease["lease"]["lease_id"],
            client_id="fast",
        )
        self.assertEqual(mds.call("list_leases")["count"], 0)

    def test_owner_checks_idempotent_release_and_invalid_mode(self) -> None:
        mds = self._rpc_mds()
        mds.call("create", path="/o")
        lease = mds.call("open", path="/o", mode="r", client_id="alice")["lease"]

        with self.assertRaises(RemoteError) as ctx:
            mds.call(
                "release_lease", lease_id=lease["lease_id"], client_id="bob"
            )
        self.assertEqual(ctx.exception.code, "LeaseOwnershipError")
        with self.assertRaises(RemoteError) as ctx:
            mds.call("renew_lease", lease_id=lease["lease_id"], client_id="bob")
        self.assertEqual(ctx.exception.code, "LeaseOwnershipError")

        renewed = mds.call(
            "renew_lease", lease_id=lease["lease_id"], client_id="alice", ttl=1.0
        )
        self.assertEqual(renewed["lease_id"], lease["lease_id"])
        self.assertTrue(
            mds.call(
                "release_lease", lease_id=lease["lease_id"], client_id="alice"
            )["released"]
        )
        self.assertFalse(
            mds.call(
                "release_lease", lease_id=lease["lease_id"], client_id="alice"
            )["released"]
        )
        with self.assertRaises(RemoteError) as ctx:
            mds.call("renew_lease", lease_id=lease["lease_id"], client_id="alice")
        self.assertEqual(ctx.exception.code, "LeaseNotFoundError")

        with self.assertRaises(RemoteError) as ctx:
            mds.call("open", path="/o", mode="append", client_id="alice")
        self.assertEqual(ctx.exception.code, "InvalidLeaseModeError")

    def test_commit_write_requires_lease_and_exact_next_version(self) -> None:
        mds = self._rpc_mds()
        created = mds.call("create", path="/c")
        inode = created["id"]
        chunks = [
            {
                "index": 0,
                "chunk_id": "meta-c1",
                "size": 5,
                "checksum": "a" * 64,
                "replicas": ["dn1", "dn2"],
            }
        ]

        with self.assertRaises(RemoteError) as ctx:
            mds.call(
                "commit_write",
                file_id=inode,
                version=1,
                chunks=chunks,
                lease_id=None,
                client_id="writer",
            )
        self.assertEqual(ctx.exception.code, "LeaseNotFoundError")

        ro = mds.call("open", path="/c", mode="r", client_id="reader")["lease"]
        with self.assertRaises(RemoteError) as ctx:
            mds.call(
                "commit_write",
                file_id=inode,
                version=1,
                chunks=chunks,
                lease_id=ro["lease_id"],
                client_id="reader",
            )
        self.assertEqual(ctx.exception.code, "LeaseModeError")
        mds.call("release_lease", lease_id=ro["lease_id"], client_id="reader")

        w = mds.call("open", path="/c", mode="w", client_id="writer")["lease"]
        with self.assertRaises(RemoteError) as ctx:
            mds.call(
                "commit_write",
                file_id=inode,
                version=5,
                chunks=chunks,
                lease_id=w["lease_id"],
                client_id="writer",
            )
        self.assertEqual(ctx.exception.code, "VersionConflictError")

        result = mds.call(
            "commit_write",
            file_id=inode,
            version=1,
            chunks=chunks,
            lease_id=w["lease_id"],
            client_id="writer",
        )
        self.assertEqual(result["version"], 1)
        self.assertEqual(result["size"], 5)
        self.assertEqual(result["chunks"], chunks)
        self.assertTrue(result["lease_released"])
        self.assertIn("notified", result["invalidations"])
        self.assertEqual(mds.call("list_leases")["count"], 0)
        stat = mds.call("stat", path="/c")
        self.assertEqual(stat["version"], 1)
        self.assertEqual(stat["size"], 5)

        w2 = mds.call("open", path="/c", mode="w", client_id="writer2")["lease"]
        with self.assertRaises(RemoteError) as ctx:
            mds.call(
                "commit_write",
                file_id=inode,
                version=2,
                chunks=chunks,
                lease_id=w2["lease_id"],
                client_id="intruder",
            )
        self.assertEqual(ctx.exception.code, "LeaseOwnershipError")
        mds.call("release_lease", lease_id=w2["lease_id"], client_id="writer2")

    # -------------------------------------------------------- concurrent T2
    def test_two_clients_concurrent_writes_serialize_without_deadlock(self) -> None:
        path = "/race.bin"
        payload_a = b"alpha-payload-" * 30
        payload_b = b"bravo-payload-" * 40
        client_a = self._client("raceA", chunk_size=16)
        client_b = self._client("raceB", chunk_size=16)
        barrier = threading.Barrier(2)

        def worker(client: DFSClient, payload: bytes) -> dict:
            barrier.wait(timeout=5.0)
            return client.write(path, payload)

        with ThreadPoolExecutor(max_workers=2) as pool:
            future_a = pool.submit(worker, client_a, payload_a)
            future_b = pool.submit(worker, client_b, payload_b)
            result_a = future_a.result(timeout=20.0)
            result_b = future_b.result(timeout=20.0)

        results = [result_a, result_b]
        self.assertEqual(sorted(int(item["version"]) for item in results), [1, 2])
        winner_index = 0 if int(result_a["version"]) == 2 else 1
        winner_payload = (payload_a, payload_b)[winner_index]

        self.assertEqual(client_a.stat(path)["version"], 2)
        self.assertEqual(client_a.read(path), winner_payload)
        self.assertEqual(client_b.read(path), winner_payload)

        winner_chunks = (len(winner_payload) + 16 - 1) // 16
        total_chunks = (
            self.dn1.store.inventory()["count"] + self.dn2.store.inventory()["count"]
        )
        self.assertEqual(total_chunks, winner_chunks * 2)
        self.assertEqual(self._rpc_mds().call("list_leases")["count"], 0)

    def test_failed_write_releases_lease_immediately(self) -> None:
        client = self._client("faillease", chunk_size=1024, replicas=2)
        original = b"first-version"
        client.write("/lease.bin", original)
        info = client.stat("/lease.bin")
        chunk = info["chunks"][0]
        primary_id = chunk["replicas"][0]
        primary = self.dn1 if primary_id == "dn1" else self.dn2
        self._stop_server(primary)

        with self.assertRaises(RPCError):
            client.write("/lease.bin", b"second-version")
        self.assertEqual(client.stat("/lease.bin")["version"], 1)
        self.assertEqual(client.read("/lease.bin"), original)
        self.assertEqual(self._rpc_mds().call("list_leases")["count"], 0)

        probe = self._rpc_mds().call("open", path="/lease.bin", mode="w", client_id="probe")
        self._rpc_mds().call(
            "release_lease",
            lease_id=probe["lease"]["lease_id"],
            client_id="probe",
        )


if __name__ == "__main__":
    unittest.main()
