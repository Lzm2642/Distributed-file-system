"""Unit tests for the D4 chunk store."""
from __future__ import annotations

import hashlib
import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor

from src.dn.storage import (
    ChecksumMismatchError,
    ChunkNotFoundError,
    ChunkTooLargeError,
    DNStore,
    InvalidChunkIdError,
    SIDECAR_SUFFIX,
    TMP_PREFIX,
)


class DNStoreTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = self._open()

    def _open(self, **kwargs) -> DNStore:
        store = DNStore(self.tmp.name, fsync=False, **kwargs)
        self.addCleanup(store.close)
        return store

    # --------------------------------------------------------------- basics
    def test_put_get_roundtrip(self) -> None:
        payload = bytes(range(256)) * 3
        meta = self.store.put_chunk("c1", payload)
        self.assertEqual(meta["chunk_id"], "c1")
        self.assertEqual(meta["size"], len(payload))
        self.assertEqual(meta["checksum"], hashlib.sha256(payload).hexdigest())

        data, fetched = self.store.get_chunk("c1")
        self.assertEqual(data, payload)
        self.assertEqual(fetched["checksum"], meta["checksum"])

    def test_empty_chunk(self) -> None:
        meta = self.store.put_chunk("empty", b"")
        self.assertEqual(meta["size"], 0)
        data, _ = self.store.get_chunk("empty")
        self.assertEqual(data, b"")

    def test_overwrite_updates_metadata(self) -> None:
        self.store.put_chunk("c1", b"version-one")
        payload = b"version-two-is-longer"
        meta = self.store.put_chunk("c1", payload)
        self.assertEqual(meta["size"], len(payload))
        data, _ = self.store.get_chunk("c1")
        self.assertEqual(data, payload)
        listing = self.store.list_chunks()
        self.assertEqual(listing["count"], 1)

    def test_checksum_expectation_accepts_and_rejects(self) -> None:
        payload = b"payload"
        digest = hashlib.sha256(payload).hexdigest()
        self.store.put_chunk("good", payload, expect_checksum=digest)
        self.store.put_chunk("bad", b"original")
        with self.assertRaises(ChecksumMismatchError):
            self.store.put_chunk("bad", b"replacement", expect_checksum="0" * 64)
        # The previous version must be intact after a rejected write.
        data, _ = self.store.get_chunk("bad")
        self.assertEqual(data, b"original")

    def test_delete_is_idempotent(self) -> None:
        self.store.put_chunk("c1", b"x")
        self.assertTrue(self.store.delete_chunk("c1")["deleted"])
        self.assertFalse(self.store.delete_chunk("c1")["deleted"])
        with self.assertRaises(ChunkNotFoundError):
            self.store.get_chunk("c1")

    def test_missing_chunk_errors(self) -> None:
        with self.assertRaises(ChunkNotFoundError):
            self.store.get_chunk("nope")
        with self.assertRaises(ChunkNotFoundError):
            self.store.stat_chunk("nope")

    def test_list_and_inventory(self) -> None:
        self.store.put_chunk("b", b"12")
        self.store.put_chunk("a", b"1234")
        listing = self.store.list_chunks()
        self.assertEqual([c["chunk_id"] for c in listing["chunks"]], ["a", "b"])
        inventory = self.store.inventory()
        self.assertEqual(inventory["count"], 2)
        self.assertEqual(inventory["total_bytes"], 6)

    # --------------------------------------------------------------- errors
    def test_invalid_chunk_ids(self) -> None:
        for bad in ("", "../evil", "a/b", ".hidden", "a b", "x" * 129, 42):
            with self.assertRaises(InvalidChunkIdError, msg=repr(bad)):
                self.store.put_chunk(bad, b"x")

    def test_chunk_too_large(self) -> None:
        small = self._open(max_chunk_bytes=4)
        with self.assertRaises(ChunkTooLargeError):
            small.put_chunk("big", b"12345")
        self.assertEqual(small.inventory()["count"], 0)

    # -------------------------------------------------------------- recovery
    def test_chunks_survive_restart(self) -> None:
        self.store.put_chunk("persisted", b"durable-bytes")
        reopened = self._open()
        data, meta = reopened.get_chunk("persisted")
        self.assertEqual(data, b"durable-bytes")
        self.assertEqual(meta["size"], 13)
        sidecar = os.path.join(reopened.chunks_dir, "persisted" + SIDECAR_SUFFIX)
        self.assertTrue(os.path.exists(sidecar))

    def test_missing_sidecar_is_rebuilt(self) -> None:
        self.store.put_chunk("recover", b"payload")
        sidecar = os.path.join(self.store.chunks_dir, "recover" + SIDECAR_SUFFIX)
        os.remove(sidecar)
        reopened = self._open()
        self.assertTrue(os.path.exists(sidecar))
        data, meta = reopened.get_chunk("recover")
        self.assertEqual(data, b"payload")
        self.assertEqual(meta["checksum"], hashlib.sha256(b"payload").hexdigest())

    def test_orphan_sidecar_and_temp_files_are_cleaned(self) -> None:
        orphan = os.path.join(self.store.chunks_dir, "ghost" + SIDECAR_SUFFIX)
        with open(orphan, "w", encoding="utf-8") as fh:
            fh.write("{}")
        stale_tmp = os.path.join(self.store.chunks_dir, TMP_PREFIX + "old.tmp")
        with open(stale_tmp, "wb") as fh:
            fh.write(b"leftover")

        reopened = self._open()
        self.assertFalse(os.path.exists(orphan))
        self.assertFalse(os.path.exists(stale_tmp))
        self.assertEqual(reopened.inventory()["count"], 0)

    def test_corruption_is_detected_on_read(self) -> None:
        self.store.put_chunk("victim", b"correct-bytes")
        path = os.path.join(self.store.chunks_dir, "victim.dat")
        with open(path, "wb") as fh:
            fh.write(b"tampered")

        with self.assertRaises(ChecksumMismatchError):
            self.store.get_chunk("victim")
        # The recorded checksum must not be silently rewritten.
        stat = self.store.stat_chunk("victim")
        self.assertEqual(stat["checksum"], hashlib.sha256(b"correct-bytes").hexdigest())

    def test_no_temp_files_left_after_put(self) -> None:
        self.store.put_chunk("c1", b"payload")
        leftovers = [n for n in os.listdir(self.store.chunks_dir) if n.startswith(TMP_PREFIX)]
        self.assertEqual(leftovers, [])

    # ------------------------------------------------------------ concurrency
    def test_concurrent_puts_and_gets(self) -> None:
        def worker(index: int) -> bytes:
            chunk_id = f"chunk{index}"
            payload = f"payload-{index}".encode("utf-8") * 100
            self.store.put_chunk(chunk_id, payload)
            data, _ = self.store.get_chunk(chunk_id)
            return data

        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(worker, range(6)))
        for index, data in enumerate(results):
            self.assertEqual(data, f"payload-{index}".encode("utf-8") * 100)
        self.assertEqual(self.store.inventory()["count"], 6)


if __name__ == "__main__":
    unittest.main()
