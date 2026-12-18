"""D19 bonus: owner/group/other permission bits on files and directories."""
from __future__ import annotations

import os
import tempfile
import unittest

from src.client.fs import DFSClient
from src.common.errors import RemoteError
from src.dn.server import build_server as build_dn
from src.mds.server import build_server as build_mds


class PermissionBonusTest(unittest.TestCase):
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

    def _client(self, name: str, **kwargs) -> DFSClient:
        client = DFSClient(
            host="127.0.0.1",
            mds_port=self.mds.port,
            dn_ports={"dn1": self.dn1.port, "dn2": self.dn2.port},
            client_name=name,
            log_dir=self.log_dir,
            chunk_size=64,
            cache_dir=os.path.join(self.root, "cache", name),
            **kwargs,
        )
        self.addCleanup(client.close)
        return client

    def test_owner_group_other_enforcement(self) -> None:
        alice = self._client(
            "alice", user="alice", groups=["dev", "alice"], group="dev"
        )
        bob = self._client("bob", user="bob", groups=["dev", "bob"], group="dev")
        carol = self._client("carol", user="carol", groups=["users"], group="users")
        root = self._client("rootadmin")

        root.mkdir("/shared", mode=0o777)
        alice.mkdir("/shared/perm", mode=0o755)
        alice.touch("/shared/perm/doc.txt", mode=0o640)
        written = alice.write("/shared/perm/doc.txt", b"secret-v1")
        self.assertEqual(written["version"], 1)
        info = alice.stat("/shared/perm/doc.txt")
        self.assertEqual(info["owner"], "alice")
        self.assertEqual(info["group"], "dev")
        self.assertEqual(info["mode"], 0o640)

        # bob is in group dev: group read (4) allowed, group write (2) denied.
        self.assertEqual(bob.read("/shared/perm/doc.txt"), b"secret-v1")
        with self.assertRaises(RemoteError) as ctx:
            bob.write("/shared/perm/doc.txt", b"bob-cannot-write")
        self.assertEqual(ctx.exception.code, "PermissionDeniedError")
        self.assertEqual(alice.read("/shared/perm/doc.txt"), b"secret-v1")

        # carol is other with mode bit 0: read and stat denied.
        with self.assertRaises(RemoteError) as ctx:
            carol.read("/shared/perm/doc.txt")
        self.assertEqual(ctx.exception.code, "PermissionDeniedError")
        with self.assertRaises(RemoteError) as ctx:
            carol.stat("/shared/perm/doc.txt")
        self.assertEqual(ctx.exception.code, "PermissionDeniedError")
        self.assertFalse(os.path.exists(
            os.path.join(self.root, "cache", "carol", "v1")
        ))

        # root bypasses all bits and can update content/ownership view.
        self.assertEqual(root.read("/shared/perm/doc.txt"), b"secret-v1")
        root.write("/shared/perm/doc.txt", b"root-updated")
        self.assertEqual(alice.read("/shared/perm/doc.txt"), b"root-updated")

        ops = self._ops("bob")
        self.assertTrue(
            any(
                entry["op"] == "write"
                and entry["result"].startswith("ERROR:PermissionDeniedError")
                for entry in ops
            ),
            ops,
        )

    def test_directory_traverse_and_chmod_owner_rules(self) -> None:
        alice = self._client(
            "permAlice", user="alice", groups=["dev", "alice"], group="dev"
        )
        bob = self._client(
            "permBob", user="bob", groups=["dev", "bob"], group="dev"
        )
        root = self._client("permRoot")

        root.mkdir("/sandbox", mode=0o777)
        alice.mkdir("/sandbox/alice-only", mode=0o700)
        alice.touch("/sandbox/alice-only/private.txt", mode=0o600)
        alice.write("/sandbox/alice-only/private.txt", b"top-secret")

        # Directory has no group/other bits: bob cannot list/create/traverse.
        with self.assertRaises(RemoteError) as ctx:
            bob.ls("/sandbox/alice-only")
        self.assertEqual(ctx.exception.code, "PermissionDeniedError")
        with self.assertRaises(RemoteError) as ctx:
            bob.read("/sandbox/alice-only/private.txt")
        self.assertEqual(ctx.exception.code, "PermissionDeniedError")
        with self.assertRaises(RemoteError) as ctx:
            bob.touch("/sandbox/alice-only/new.txt")
        self.assertEqual(ctx.exception.code, "PermissionDeniedError")
        with self.assertRaises(RemoteError) as ctx:
            bob.rm("/sandbox/alice-only/private.txt")
        self.assertEqual(ctx.exception.code, "PermissionDeniedError")

        # Open directory to other rx, chmod file to 0644: bob can read/list.
        alice.chmod("/sandbox/alice-only", 0o755)
        alice.chmod("/sandbox/alice-only/private.txt", 0o644)
        self.assertEqual(bob.read("/sandbox/alice-only/private.txt"), b"top-secret")
        self.assertEqual(
            [e["name"] for e in bob.ls("/sandbox/alice-only")["entries"]],
            ["private.txt"],
        )
        # Other only has read: write still denied.
        with self.assertRaises(RemoteError) as ctx:
            bob.write("/sandbox/alice-only/private.txt", b"nope")
        self.assertEqual(ctx.exception.code, "PermissionDeniedError")

        # chmod requires owner or root.
        with self.assertRaises(RemoteError) as ctx:
            bob.chmod("/sandbox/alice-only/private.txt", 0o666)
        self.assertEqual(ctx.exception.code, "PermissionDeniedError")
        changed = alice.chmod("/sandbox/alice-only/private.txt", 0o600)
        self.assertEqual(changed["mode"], 0o600)
        with self.assertRaises(RemoteError) as ctx:
            bob.read("/sandbox/alice-only/private.txt")
        self.assertEqual(ctx.exception.code, "PermissionDeniedError")
        root_changed = root.chmod("/sandbox/alice-only/private.txt", 0o644)
        self.assertEqual(root_changed["mode"], 0o644)
        self.assertEqual(bob.read("/sandbox/alice-only/private.txt"), b"top-secret")

        # Directory mutation also needs write+execute on parent.
        alice.mkdir("/sandbox/alice-ro", mode=0o755)
        alice.chmod("/sandbox/alice-ro", 0o555)
        with self.assertRaises(RemoteError) as ctx:
            alice.touch("/sandbox/alice-ro/x.txt")
        self.assertEqual(ctx.exception.code, "PermissionDeniedError")

    def _ops(self, name: str) -> list[dict]:
        import json

        path = os.path.join(self.log_dir, f"ops-{name}.log")
        with open(path, "r", encoding="utf-8") as fh:
            return [json.loads(line) for line in fh if line.strip()]


if __name__ == "__main__":
    unittest.main()
