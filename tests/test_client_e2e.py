"""End-to-end tests for D5/D6: client operations + CLI against real servers."""
from __future__ import annotations

import contextlib
import io
import json
import logging
import os
import tempfile
import unittest

from src.client.cli import main as cli_main
from src.client.fs import ClientError, DFSClient
from src.common.errors import RemoteError
from src.dn.server import build_server as build_dn
from src.mds.server import build_server as build_mds


class ClientE2ETest(unittest.TestCase):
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
        self._register_cluster()

    def _register_cluster(self) -> None:
        for server in (self.mds, self.dn1, self.dn2):
            self.addCleanup(server.store.close)
            self.addCleanup(server.stop)

    def _client(self, name: str = "tester", **kwargs) -> DFSClient:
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

    def _ops_entries(self, client: DFSClient) -> list[dict]:
        with open(client.oplog.path, "r", encoding="utf-8") as fh:
            return [json.loads(line) for line in fh if line.strip()]

    def _chunk_total(self) -> int:
        return (
            self.dn1.store.inventory()["count"] + self.dn2.store.inventory()["count"]
        )

    # ---------------------------------------------------------- basic ops
    def test_seven_basic_operations(self) -> None:
        client = self._client("ops")
        client.mkdir("/docs")
        client.touch("/docs/note.txt")
        client.write("/docs/note.txt", "hello dfs")
        self.assertEqual(client.read("/docs/note.txt"), b"hello dfs")

        info = client.stat("/docs/note.txt")
        self.assertEqual(info["size"], 9)
        self.assertEqual(info["version"], 1)
        self.assertEqual(info["kind"], "file")

        listing = client.ls("/docs")
        self.assertEqual([e["name"] for e in listing["entries"]], ["note.txt"])
        root_names = [e["name"] for e in client.ls("/")["entries"]]
        self.assertEqual(root_names, ["docs"])

        client.rm("/docs/note.txt")
        client.rm("/docs")
        with self.assertRaises(RemoteError) as ctx:
            client.stat("/docs")
        self.assertEqual(ctx.exception.code, "NotFoundError")
        self.assertEqual(self._chunk_total(), 0)

    def test_binary_multichunk_and_replica_placement(self) -> None:
        client = self._client("bin", chunk_size=64)
        payload = bytes(range(256)) * 3  # 768 bytes -> 12 chunks
        client.write("/blob.bin", payload)
        self.assertEqual(client.read("/blob.bin"), payload)

        info = client.stat("/blob.bin")
        chunks = info["chunks"]
        self.assertEqual(len(chunks), 12)
        self.assertEqual([c["index"] for c in chunks], list(range(12)))
        used = set()
        for chunk in chunks:
            self.assertEqual(len(chunk["replicas"]), 2)
            self.assertEqual(set(chunk["replicas"]), {"dn1", "dn2"})
            for dn_id in chunk["replicas"]:
                used.add(dn_id)
                # Every replica named in the metadata really exists on that node.
                meta = getattr(self, dn_id).store.stat_chunk(chunk["chunk_id"])
                self.assertEqual(meta["checksum"], chunk["checksum"])
                self.assertEqual(meta["size"], chunk["size"])
        self.assertEqual(used, {"dn1", "dn2"})

    def test_overwrite_bumps_version_and_collects_old_chunks(self) -> None:
        client = self._client("overwrite", chunk_size=8)
        first = client.write("/f", b"0123456789abcdef")
        self.assertEqual(first["version"], 1)
        self.assertEqual(self._chunk_total(), 4)  # 2 chunks x 2 replicas

        second = client.write("/f", b"short")
        self.assertEqual(second["version"], 2)
        self.assertEqual(client.read("/f"), b"short")
        # Old chunks (both replicas) were deleted, only the new chunk remains.
        self.assertEqual(self._chunk_total(), 2)

    def test_empty_file(self) -> None:
        client = self._client("empty")
        client.touch("/empty")
        self.assertEqual(client.read("/empty"), b"")
        written = client.write("/empty", b"")
        self.assertEqual(written["version"], 1)
        self.assertEqual(written["chunks"], [])
        self.assertEqual(client.read("/empty"), b"")

    # -------------------------------------------------------------- logging
    def test_operation_log_fields(self) -> None:
        client = self._client("logfmt")
        client.mkdir("/x")
        client.write("/x/a.txt", "abc")
        client.read("/x/a.txt")
        client.ls("/x")
        client.stat("/x/a.txt")
        client.rm("/x/a.txt")
        client.rm("/x")

        entries = self._ops_entries(client)
        self.assertEqual(
            [e["op"] for e in entries],
            ["mkdir", "write", "read", "ls", "stat", "rm", "rm"],
        )
        required = {"ts", "pid", "op", "file", "ver", "result"}
        for entry in entries:
            self.assertTrue(required.issubset(entry), entry)
            self.assertEqual(entry["pid"], os.getpid())
            self.assertEqual(entry["result"], "OK")
        write_entry = entries[1]
        self.assertEqual(write_entry["file"], "/x/a.txt")
        self.assertEqual(write_entry["ver"], 1)
        self.assertEqual(write_entry["detail"]["bytes"], 3)
        self.assertEqual(entries[2]["ver"], 1)  # read logged the inode version

    def test_failures_are_logged(self) -> None:
        client = self._client("errlog")
        client.mkdir("/d")

        with self.assertRaises(RemoteError):
            client.mkdir("/d")  # already exists
        with self.assertRaises(RemoteError):
            client.read("/missing")
        with self.assertRaises(RemoteError):
            client.write("/nope/file", b"x")  # parent directory missing
        with self.assertRaises(ClientError):
            client.touch("/d")  # cannot touch a directory
        with self.assertRaises(ClientError):
            client.read("/d")

        entries = self._ops_entries(client)
        self.assertEqual(entries[0]["result"], "OK")
        failed = entries[1:]
        self.assertEqual(len(failed), 5)
        for entry in failed:
            self.assertTrue(entry["result"].startswith("ERROR:"), entry)
            self.assertIsNone(entry["ver"])
        self.assertTrue(failed[0]["result"].startswith("ERROR:AlreadyExistsError"))
        self.assertTrue(failed[1]["result"].startswith("ERROR:NotFoundError"))
        self.assertTrue(failed[3]["result"].startswith("ERROR:IS_A_DIRECTORY"))

    # ----------------------------------------------------------- persistence
    def test_new_client_process_reads_existing_data(self) -> None:
        writer = self._client("writer")
        payload = b"\x00\x01\x02" * 100
        writer.write("/persist.bin", payload)
        writer.close()

        reader = self._client("reader")
        self.assertEqual(reader.read("/persist.bin"), payload)

    def test_data_and_metadata_survive_cluster_restart(self) -> None:
        client = self._client("restart1")
        payload = b"survives-restart" * 30
        client.mkdir("/keep")
        client.write("/keep/f.bin", payload)
        client.close()

        for server in (self.mds, self.dn1, self.dn2):
            server.stop()
            server.store.close()

        self.mds = build_mds("127.0.0.1", 0, data_dir=os.path.join(self.root, "mds"))
        self.dn1 = build_dn("dn1", "127.0.0.1", 0, data_dir=os.path.join(self.root, "dn1"))
        self.dn2 = build_dn("dn2", "127.0.0.1", 0, data_dir=os.path.join(self.root, "dn2"))
        for server in (self.mds, self.dn1, self.dn2):
            server.start()
        self._register_cluster()

        client2 = self._client("restart2")
        self.assertEqual(client2.read("/keep/f.bin"), payload)
        names = [e["name"] for e in client2.ls("/keep")["entries"]]
        self.assertEqual(names, ["f.bin"])

    # ------------------------------------------------------------------ CLI
    def _cleanup_logging(self) -> None:
        root = logging.getLogger()
        for handler in list(root.handlers):
            root.removeHandler(handler)
            try:
                handler.close()
            except Exception:  # noqa: BLE001
                pass
        if hasattr(root, "_dfs_configured"):
            delattr(root, "_dfs_configured")

    def test_cli_end_to_end(self) -> None:
        self.addCleanup(self._cleanup_logging)
        common = [
            "--host", "127.0.0.1",
            "--mds-port", str(self.mds.port),
            "--dn1-port", str(self.dn1.port),
            "--dn2-port", str(self.dn2.port),
            "--name", "cli-e2e",
            "--log-dir", self.log_dir,
            "--cache-dir", os.path.join(self.root, "cache", "cli-e2e"),
        ]

        def run(args: list[str]) -> tuple[int, str, str]:
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                code = cli_main(args + common)
            return code, out.getvalue(), err.getvalue()

        self.assertEqual(run(["mkdir", "/cli"])[0], 0)
        self.assertEqual(run(["touch", "/cli/empty.txt"])[0], 0)

        local_src = os.path.join(self.root, "upload.bin")
        payload = b"cli-binary-\x00\x01\x02" * 40
        with open(local_src, "wb") as fh:
            fh.write(payload)
        self.assertEqual(run(["write", "/cli/up.bin", "--file", local_src])[0], 0)

        local_dst = os.path.join(self.root, "download.bin")
        code, out, _ = run(["read", "/cli/up.bin", "--out", local_dst])
        self.assertEqual(code, 0)
        self.assertIn("OK read /cli/up.bin", out)
        with open(local_dst, "rb") as fh:
            self.assertEqual(fh.read(), payload)

        code, out, _ = run(["ls", "/cli"])
        self.assertEqual(code, 0)
        self.assertIn("up.bin", out)
        self.assertIn("empty.txt", out)

        code, out, _ = run(["stat", "/cli/up.bin"])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out)["size"], len(payload))

        self.assertEqual(run(["write", "/cli/text.txt", "--text", "hello"])[0], 0)
        code, out, _ = run(["read", "/cli/text.txt", "--out", os.path.join(self.root, "t.txt")])
        self.assertEqual(code, 0)
        with open(os.path.join(self.root, "t.txt"), "rb") as fh:
            self.assertEqual(fh.read(), b"hello")

        for path in ("/cli/up.bin", "/cli/empty.txt", "/cli/text.txt", "/cli"):
            code, _, _ = run(["rm", path])
            self.assertEqual(code, 0, path)

        code, _, err = run(["stat", "/cli"])
        self.assertEqual(code, 1)
        self.assertIn("NotFoundError", err)

        ops_path = os.path.join(self.log_dir, "ops-cli-e2e.log")
        with open(ops_path, "r", encoding="utf-8") as fh:
            ops = [json.loads(line) for line in fh if line.strip()]
        self.assertEqual(ops[0]["op"], "mkdir")
        self.assertEqual(ops[-1]["result"].startswith("ERROR:NotFoundError"), True)


if __name__ == "__main__":
    unittest.main()
