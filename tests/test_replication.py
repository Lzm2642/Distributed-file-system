"""D8-D9 tests: replication pipeline, MDS replica table and write rollback."""
from __future__ import annotations

import base64
import hashlib
import os
import tempfile
import unittest
from unittest import mock

from src.client.fs import DFSClient
from src.common.errors import RPCError, RemoteError
from src.dn.server import build_server as build_dn
from src.dn.storage import ChunkNotFoundError
from src.mds.server import build_server as build_mds
from src.rpc.client import RPCClient


class ReplicationPipelineTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = self.tmp.name
        self.log_dir = os.path.join(self.root, "logs")
        self.mds = self._start_mds()
        self.dn1 = self._start_dn("dn1")
        self.dn2 = self._start_dn("dn2")

    def _start_mds(self):
        server = build_mds("127.0.0.1", 0, data_dir=os.path.join(self.root, "mds"))
        server.start()
        self.addCleanup(self._stop_server, server)
        return server

    def _start_dn(self, dn_id: str):
        server = build_dn(dn_id, "127.0.0.1", 0, data_dir=os.path.join(self.root, dn_id))
        server.start()
        self.addCleanup(self._stop_server, server)
        return server

    @staticmethod
    def _stop_server(server) -> None:
        if getattr(server, "_test_stopped", False):
            return
        server._test_stopped = True
        server.stop()
        server.store.close()

    def _client(self, name: str = "repl", **kwargs) -> DFSClient:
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

    def _rpc(self, server) -> RPCClient:
        client = RPCClient("repl-test", "127.0.0.1", server.port, timeout=5.0)
        self.addCleanup(client.close)
        return client

    @staticmethod
    def _hop(dn_id: str, port: int) -> dict:
        return {"dn_id": dn_id, "host": "127.0.0.1", "port": port}

    def _dead_port(self) -> int:
        temp = build_dn(
            "dead", "127.0.0.1", 0, data_dir=os.path.join(self.root, "dead")
        )
        temp.start()
        port = temp.port
        temp.stop()
        temp.store.close()
        return port

    # -------------------------------------------------------------- pipeline
    def test_direct_pipeline_stores_and_acks_both_replicas(self) -> None:
        payload = b"pipeline-payload-\x00\xff" * 40
        digest = hashlib.sha256(payload).hexdigest()
        encoded = base64.b64encode(payload).decode("ascii")

        reply = self._rpc(self.dn1).call(
            "put_chunk",
            chunk_id="pipe-c1",
            data=encoded,
            checksum=digest,
            pipeline=[self._hop("dn2", self.dn2.port)],
        )
        self.assertEqual(reply["dn_id"], "dn1")
        self.assertEqual(reply["replicas"], ["dn1", "dn2"])
        self.assertTrue(reply["fsynced"])
        self.assertEqual(reply["checksum"], digest)
        self.assertEqual(reply["size"], len(payload))

        for dn_id, server in (("dn1", self.dn1), ("dn2", self.dn2)):
            data, meta = server.store.get_chunk("pipe-c1")
            self.assertEqual(data, payload, dn_id)
            self.assertEqual(meta["checksum"], digest, dn_id)
            fetched = self._rpc(server).call("get_chunk", chunk_id="pipe-c1")
            self.assertEqual(base64.b64decode(fetched["data"]), payload)
            self.assertEqual(fetched["checksum"], digest)

    def test_pipeline_fsyncs_every_replica_before_ack(self) -> None:
        payload = b"durable-pipeline"
        digest = hashlib.sha256(payload).hexdigest()
        encoded = base64.b64encode(payload).decode("ascii")
        real_fsync = os.fsync
        calls: list[int] = []

        def counting_fsync(fd: int) -> None:
            calls.append(fd)
            real_fsync(fd)

        with mock.patch("src.dn.storage.os.fsync", side_effect=counting_fsync):
            reply = self._rpc(self.dn1).call(
                "put_chunk",
                chunk_id="fsync-c1",
                data=encoded,
                checksum=digest,
                pipeline=[self._hop("dn2", self.dn2.port)],
            )

        self.assertEqual(reply["replicas"], ["dn1", "dn2"])
        # chunk + sidecar on each of the two data nodes
        self.assertGreaterEqual(len(calls), 4)

    def test_pipeline_failure_rolls_back_primary(self) -> None:
        payload = b"will-fail"
        encoded = base64.b64encode(payload).decode("ascii")
        dead_port = self._dead_port()

        with self.assertRaises(RemoteError) as ctx:
            self._rpc(self.dn1).call(
                "put_chunk",
                chunk_id="rollback-c1",
                data=encoded,
                checksum=hashlib.sha256(payload).hexdigest(),
                pipeline=[self._hop("dn2", dead_port)],
            )
        self.assertEqual(ctx.exception.code, "ReplicationError")
        self.assertEqual(self.dn1.store.inventory()["count"], 0)
        with self.assertRaises(ChunkNotFoundError):
            self.dn1.store.stat_chunk("rollback-c1")
        self.assertEqual(self.dn2.store.inventory()["count"], 0)

    def test_invalid_pipeline_and_bad_checksum_write_nothing(self) -> None:
        client = self._rpc(self.dn1)
        payload = b"abc"
        encoded = base64.b64encode(payload).decode("ascii")

        for bad_pipeline in (
            "dn2",
            [{"dn_id": "dn2", "host": "127.0.0.1"}],
            [{"dn_id": "dn1", "host": "127.0.0.1", "port": self.dn1.port}],
        ):
            with self.assertRaises(RemoteError) as ctx:
                client.call(
                    "put_chunk",
                    chunk_id="bad-pipe",
                    data=encoded,
                    pipeline=bad_pipeline,
                )
            self.assertEqual(ctx.exception.code, "InvalidPipelineError")

        with self.assertRaises(RemoteError) as ctx:
            client.call(
                "put_chunk",
                chunk_id="bad-sum",
                data=encoded,
                checksum="0" * 64,
                pipeline=[self._hop("dn2", self.dn2.port)],
            )
        self.assertEqual(ctx.exception.code, "ChecksumMismatchError")
        self.assertEqual(self.dn1.store.inventory()["count"], 0)
        self.assertEqual(self.dn2.store.inventory()["count"], 0)

    # ------------------------------------------------------------- client e2e
    def test_client_write_replicates_to_both_dns_and_records_replica_table(self) -> None:
        client = self._client("repl", chunk_size=64)
        payload = bytes(range(256)) * 2  # 512 bytes -> 8 chunks
        client.write("/data.bin", payload)

        info = client.stat("/data.bin")
        chunks = info["chunks"]
        self.assertEqual(len(chunks), 8)
        for chunk in chunks:
            self.assertEqual(len(chunk["replicas"]), 2)
            self.assertEqual(set(chunk["replicas"]), {"dn1", "dn2"})
            start = chunk["index"] * 64
            expected = payload[start : start + 64]
            for server in (self.dn1, self.dn2):
                data, meta = server.store.get_chunk(chunk["chunk_id"])
                self.assertEqual(data, expected)
                self.assertEqual(meta["checksum"], chunk["checksum"])
        self.assertEqual(chunks[0]["replicas"][0] != chunks[1]["replicas"][0], True)
        self.assertEqual(client.read("/data.bin"), payload)

        table = self._rpc(self.mds).call("replica_table")
        self.assertEqual(table["count"], 8)
        by_id = {entry["chunk_id"]: entry for entry in table["chunks"]}
        for chunk in chunks:
            entry = by_id[chunk["chunk_id"]]
            self.assertEqual(entry["inode_id"], info["id"])
            self.assertEqual(entry["version"], 1)
            self.assertEqual(entry["index"], chunk["index"])
            self.assertEqual(entry["size"], chunk["size"])
            self.assertEqual(entry["checksum"], chunk["checksum"])
            self.assertEqual(entry["replicas"], chunk["replicas"])
            self.assertEqual(entry["primary"], chunk["replicas"][0])
            single = self._rpc(self.mds).call(
                "get_replicas", chunk_id=chunk["chunk_id"]
            )
            self.assertEqual(single, entry)

        with self.assertRaises(RemoteError) as ctx:
            self._rpc(self.mds).call("get_replicas", chunk_id="no-such-chunk")
        self.assertEqual(ctx.exception.code, "NotFoundError")

        client.write("/data.bin", b"new-content")
        table2 = self._rpc(self.mds).call("replica_table")
        self.assertEqual(table2["count"], 1)
        self.assertEqual(table2["chunks"][0]["version"], 2)
        self.assertEqual(table2["chunks"][0]["replicas"], ["dn1", "dn2"])
        self.assertNotEqual(table2["chunks"][0]["chunk_id"], chunks[0]["chunk_id"])

        client.rm("/data.bin")
        self.assertEqual(self._rpc(self.mds).call("replica_table")["count"], 0)

    def test_degraded_write_when_secondary_dn_is_down_marks_pending(self) -> None:
        client = self._client("degraded", chunk_size=1024)
        original = b"version-one-payload" * 10
        client.write("/doc.bin", original)
        info = client.stat("/doc.bin")
        self.assertEqual(len(info["chunks"]), 1)
        chunk = info["chunks"][0]
        self.assertEqual(len(chunk["replicas"]), 2)
        primary_id, secondary_id = chunk["replicas"]
        primary = self.dn1 if primary_id == "dn1" else self.dn2
        secondary = self.dn2 if secondary_id == "dn2" else self.dn1
        before_primary = primary.store.inventory()["count"]

        self._stop_server(secondary)
        updated_payload = b"version-two-payload" * 20
        result = client.write("/doc.bin", updated_payload)
        self.assertEqual(result["version"], 2)
        self.assertTrue(result["degraded"])
        self.assertEqual(result["degraded_chunks"], 1)

        after = client.stat("/doc.bin")
        self.assertEqual(after["version"], 2)
        self.assertEqual(len(after["chunks"]), 1)
        new_chunk = after["chunks"][0]
        self.assertEqual(new_chunk["replicas"], [primary_id])
        self.assertEqual(new_chunk["pending_replicas"], [secondary_id])
        self.assertEqual(client.read("/doc.bin"), updated_payload)
        self.assertEqual(primary.store.inventory()["count"], before_primary)
        self.assertEqual(
            primary.store.stat_chunk(f"c{info['id']}-v2-i0")["checksum"],
            new_chunk["checksum"],
        )
        entry = self._rpc(self.mds).call(
            "get_replicas", chunk_id=new_chunk["chunk_id"]
        )
        self.assertEqual(entry["replicas"], [primary_id])
        self.assertEqual(entry["pending_replicas"], [secondary_id])
        self.assertEqual(entry["state"], "degraded")
        pending = self._rpc(self.mds).call("pending_repairs")
        self.assertEqual(pending["count"], 1)
        self.assertEqual(pending["repairs"][0]["chunk_id"], new_chunk["chunk_id"])

    def test_write_rolls_back_and_releases_lease_when_primary_is_down(self) -> None:
        client = self._client("primarydown", chunk_size=1024)
        original = b"primary-rollback" * 10
        client.write("/primary.bin", original)
        info = client.stat("/primary.bin")
        chunk = info["chunks"][0]
        primary_id, _secondary_id = chunk["replicas"]
        primary = self.dn1 if primary_id == "dn1" else self.dn2
        secondary = self.dn2 if primary_id == "dn1" else self.dn1
        before_secondary = secondary.store.inventory()["count"]
        self._stop_server(primary)

        with self.assertRaises(RPCError):
            client.write("/primary.bin", b"must-not-commit")
        after = client.stat("/primary.bin")
        self.assertEqual(after["version"], 1)
        self.assertEqual(after["chunks"], info["chunks"])
        self.assertEqual(client.read("/primary.bin"), original)
        self.assertEqual(secondary.store.inventory()["count"], before_secondary)
        self.assertEqual(self._rpc(self.mds).call("pending_repairs")["count"], 0)
        self.assertEqual(self._rpc(self.mds).call("list_leases")["count"], 0)

    def test_single_replica_configuration_still_supported(self) -> None:
        client = self._client("single", replicas=1)
        client.write("/one.bin", b"single-copy")
        info = client.stat("/one.bin")
        self.assertEqual(len(info["chunks"][0]["replicas"]), 1)
        total = (
            self.dn1.store.inventory()["count"] + self.dn2.store.inventory()["count"]
        )
        self.assertEqual(total, 1)
        self.assertEqual(client.read("/one.bin"), b"single-copy")
        table = self._rpc(self.mds).call("replica_table")
        self.assertEqual(table["count"], 1)
        self.assertEqual(len(table["chunks"][0]["replicas"]), 1)

    def test_replica_table_survives_mds_restart(self) -> None:
        client = self._client("mdsrestart", chunk_size=1024)
        payload = b"replica-table-restart" * 5
        client.write("/r.bin", payload)
        expected = self._rpc(self.mds).call("replica_table")
        self.assertEqual(expected["count"], 1)

        self._stop_server(self.mds)
        self.mds = self._start_mds()

        self.assertEqual(self._rpc(self.mds).call("replica_table"), expected)
        reader = self._client("mdsrestart2")
        self.assertEqual(reader.read("/r.bin"), payload)


if __name__ == "__main__":
    unittest.main()
