"""Unit tests for the D2-D3 metadata store (namespace + WAL + snapshot)."""
from __future__ import annotations

import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor

from src.mds.metadata import (
    AlreadyExistsError,
    DirectoryNotEmptyError,
    InvalidPathError,
    IsADirectoryError,
    MetadataStore,
    NotADirectoryError,
    NotFoundError,
)


class MetadataStoreTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.data_dir = self.tmp.name
        # checkpoint_every=0 disables automatic checkpoints so tests control
        # explicitly whether data lives in the snapshot or only in the WAL.
        self.store = self._open()

    def _open(self, **kwargs) -> MetadataStore:
        store = MetadataStore(self.data_dir, checkpoint_every=0, **kwargs)
        self.addCleanup(store.close)
        return store

    # --------------------------------------------------------------- basics
    def test_root_exists(self) -> None:
        root = self.store.stat("/")
        self.assertEqual(root["kind"], "dir")
        self.assertEqual(root["id"], 1)
        self.assertEqual(root["path"], "/")

    def test_create_stat_and_list(self) -> None:
        self.store.mkdir("/docs")
        created = self.store.create("/docs/readme.txt")
        self.assertEqual(created["kind"], "file")
        self.assertEqual(created["size"], 0)
        self.assertEqual(created["version"], 0)

        stat = self.store.stat("/docs/readme.txt")
        self.assertEqual(stat["name"], "readme.txt")
        self.assertEqual(stat["path"], "/docs/readme.txt")

        listing = self.store.list_dir("/docs")
        self.assertEqual([entry["name"] for entry in listing["entries"]], ["readme.txt"])

    def test_nested_directories_and_path_normalisation(self) -> None:
        self.store.mkdir("/a")
        self.store.mkdir("/a/b")
        self.store.create("/a/b/c.txt")
        self.assertEqual(self.store.normalize_path("//a//b/"), "/a/b")
        self.assertEqual(self.store.stat("//a/b/")["name"], "b")
        self.assertEqual(self.store.stat("/a/b/c.txt")["kind"], "file")
        listing = self.store.list_dir("/")
        self.assertEqual([e["name"] for e in listing["entries"]], ["a"])

    def test_list_root_returns_sorted_children(self) -> None:
        for name in ("zeta", "alpha", "mid"):
            self.store.mkdir(f"/{name}")
        names = [e["name"] for e in self.store.list_dir("/")["entries"]]
        self.assertEqual(names, ["alpha", "mid", "zeta"])

    # --------------------------------------------------------------- errors
    def test_invalid_paths(self) -> None:
        for bad in ("relative/path", "", "/a/../b", None, 123):
            with self.assertRaises(InvalidPathError):
                self.store.stat(bad)

    def test_duplicate_create(self) -> None:
        self.store.create("/f")
        with self.assertRaises(AlreadyExistsError):
            self.store.create("/f")
        with self.assertRaises(AlreadyExistsError):
            self.store.mkdir("/f")

    def test_missing_parent(self) -> None:
        with self.assertRaises(NotFoundError):
            self.store.create("/nope/file")
        with self.assertRaises(NotFoundError):
            self.store.stat("/nope")

    def test_delete_directory_requires_empty(self) -> None:
        self.store.mkdir("/d")
        self.store.create("/d/f")
        with self.assertRaises(DirectoryNotEmptyError):
            self.store.delete("/d")
        self.store.delete("/d/f")
        self.assertEqual(self.store.delete("/d")["deleted"], "/d")

    def test_delete_root_rejected(self) -> None:
        with self.assertRaises(InvalidPathError):
            self.store.delete("/")

    def test_list_on_file_rejected(self) -> None:
        self.store.create("/f")
        with self.assertRaises(NotADirectoryError):
            self.store.list_dir("/f")
        with self.assertRaises(NotADirectoryError):
            self.store.stat("/f/child")

    def test_file_name_too_long(self) -> None:
        with self.assertRaises(InvalidPathError):
            self.store.create("/" + "x" * 256)

    # ----------------------------------------------------------- persistence
    def test_snapshot_roundtrip(self) -> None:
        self.store.mkdir("/data")
        self.store.create("/data/a.txt")
        self.store.mkdir("/data/sub")
        self.store.checkpoint()
        expected = self.store.dump()
        self.store.close()

        reopened = self._open()
        self.assertEqual(reopened.dump(), expected)
        self.assertEqual(reopened.stat("/data/a.txt")["kind"], "file")

    def test_wal_replay_without_checkpoint(self) -> None:
        self.store.mkdir("/wal")
        self.store.create("/wal/x")
        self.store.delete("/wal/x")
        expected = self.store.dump()
        self.assertEqual(self.store.seq, 3)
        self.assertGreater(os.path.getsize(self.store.wal_path), 0)
        self.store.simulate_crash()

        reopened = self._open()
        self.assertEqual(reopened.dump(), expected)
        self.assertEqual(reopened.stat("/wal")["kind"], "dir")
        with self.assertRaises(NotFoundError):
            reopened.stat("/wal/x")

    def test_snapshot_plus_wal(self) -> None:
        self.store.mkdir("/phase1")
        self.store.checkpoint()
        self.store.mkdir("/phase1/phase2")
        self.store.create("/phase1/phase2/file.bin")
        expected = self.store.dump()
        self.store.simulate_crash()

        reopened = self._open()
        self.assertEqual(reopened.dump(), expected)
        # Recovery checkpoints, so the WAL must be empty afterwards.
        self.assertEqual(os.path.getsize(reopened.wal_path), 0)

    def test_corrupt_wal_tail_is_truncated(self) -> None:
        self.store.mkdir("/good")
        self.store.checkpoint()
        self.store.mkdir("/also_good")
        self.store.simulate_crash()

        with open(self.store.wal_path, "a", encoding="utf-8") as fh:
            fh.write('{"seq": 99, "op": "mkd')  # torn write, no newline

        reopened = self._open()
        self.assertEqual(reopened.stat("/good")["kind"], "dir")
        self.assertEqual(reopened.stat("/also_good")["kind"], "dir")
        # The corrupt tail was dropped, so new mutations keep working.
        reopened.mkdir("/after_repair")
        self.assertEqual(reopened.stat("/after_repair")["kind"], "dir")

    def test_inode_ids_continue_after_restart(self) -> None:
        first = self.store.create("/a")
        self.store.checkpoint()
        self.store.close()

        reopened = self._open()
        second = reopened.create("/b")
        self.assertGreater(second["id"], first["id"])

    def test_update_is_persisted(self) -> None:
        created = self.store.create("/blob.bin")
        chunks = [{"index": 0, "chunk_id": "c1", "checksum": "abc", "replicas": ["dn1", "dn2"]}]
        updated = self.store.update(
            created["id"], {"size": 4242, "version": 7, "chunks": chunks, "mtime": 111.5}
        )
        self.assertEqual(updated["size"], 4242)
        self.assertEqual(updated["version"], 7)
        self.assertEqual(updated["chunks"], chunks)
        self.store.simulate_crash()

        reopened = self._open()
        stat = reopened.stat("/blob.bin")
        self.assertEqual(stat["size"], 4242)
        self.assertEqual(stat["version"], 7)
        self.assertEqual(stat["chunks"], chunks)

    def test_update_rejects_bad_requests(self) -> None:
        file_inode = self.store.create("/f")
        dir_inode = self.store.mkdir("/d")
        with self.assertRaises(IsADirectoryError):
            self.store.update(dir_inode["id"], {"size": 1})
        with self.assertRaises(NotFoundError):
            self.store.update(9999, {"size": 1})
        with self.assertRaises(Exception):
            self.store.update(file_inode["id"], {"size": 1, "version": -1})
        with self.assertRaises(Exception):
            self.store.update(file_inode["id"], {"unknown": 1})

    def test_replica_table_tracks_chunks_wal_replay_and_delete(self) -> None:
        created = self.store.create("/r.bin")
        chunks = [
            {"index": 0, "chunk_id": "cr1", "size": 3, "checksum": "aa", "replicas": ["dn1", "dn2"]},
            {"index": 1, "chunk_id": "cr2", "size": 4, "checksum": "bb", "replicas": ["dn2", "dn1"]},
        ]
        self.store.update(created["id"], {"size": 7, "version": 1, "chunks": chunks})
        table = self.store.replica_table()
        self.assertEqual(table["count"], 2)
        entry = self.store.get_replicas("cr1")
        self.assertEqual(entry["primary"], "dn1")
        self.assertEqual(entry["replicas"], ["dn1", "dn2"])
        self.assertEqual(entry["inode_id"], created["id"])
        self.assertEqual(entry["version"], 1)
        with self.assertRaises(NotFoundError):
            self.store.get_replicas("missing")
        self.store.simulate_crash()

        reopened = self._open()
        self.assertEqual(reopened.replica_table(), table)
        new_chunks = [
            {"index": 0, "chunk_id": "cr3", "size": 1, "checksum": "cc", "replicas": ["dn2", "dn1"]}
        ]
        reopened.update(created["id"], {"size": 1, "version": 2, "chunks": new_chunks})
        self.assertEqual(
            [e["chunk_id"] for e in reopened.replica_table()["chunks"]], ["cr3"]
        )
        reopened.delete("/r.bin")
        self.assertEqual(reopened.replica_table()["count"], 0)

    def test_replica_table_survives_snapshot(self) -> None:
        created = self.store.create("/s.bin")
        chunks = [
            {"index": 0, "chunk_id": "cs1", "size": 5, "checksum": "dd", "replicas": ["dn1", "dn2"]}
        ]
        self.store.update(created["id"], {"size": 5, "version": 1, "chunks": chunks})
        self.store.checkpoint()
        expected = self.store.replica_table()
        self.store.close()

        reopened = self._open()
        self.assertEqual(reopened.replica_table(), expected)
        self.assertEqual(reopened.get_replicas("cs1")["replicas"], ["dn1", "dn2"])

    def test_crud_survives_multiple_restarts(self) -> None:
        self.store.mkdir("/p")
        self.store.close()
        for round_no in range(3):
            store = self._open()
            store.create(f"/p/file{round_no}")
            store.checkpoint()
            store.close()

        final = self._open()
        names = [e["name"] for e in final.list_dir("/p")["entries"]]
        self.assertEqual(names, ["file0", "file1", "file2"])

    # ------------------------------------------------------------ concurrency
    def test_concurrent_mutations(self) -> None:
        def worker(index: int) -> None:
            self.store.mkdir(f"/dir{index}")
            self.store.create(f"/dir{index}/f")

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(worker, range(8)))
        listing = self.store.list_dir("/")
        self.assertEqual(len(listing["entries"]), 8)
        self.assertEqual(self.store.inode_count, 1 + 8 * 2)

    def test_checkpoint_reports_state(self) -> None:
        self.store.mkdir("/x")
        info = self.store.checkpoint()
        self.assertEqual(info["inodes"], 2)
        self.assertEqual(os.path.getsize(self.store.wal_path), 0)


if __name__ == "__main__":
    unittest.main()
