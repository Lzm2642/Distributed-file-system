"""Chunk storage for a data node.

Layout::

    <data_dir>/
        chunks/
            <chunk_id>.dat          # raw bytes
            <chunk_id>.meta.json    # {"chunk_id", "size", "checksum", "created"}

Guarantees
----------
* Two-phase write: the chunk body is written to a temp file, fsync'ed and
  atomically renamed; the checksum sidecar is replaced afterwards. A crash
  between the two steps is repaired at startup.
* SHA-256 is verified when data is read back, so silent corruption is turned
  into an explicit ``ChecksumMismatchError`` (D15 uses this to trigger repair).
* Every operation takes one lock, so the RPC server's threads can call the
  store concurrently.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import threading
import time
import uuid
from dataclasses import dataclass

from src.common.config import MAX_CHUNK_BYTES

CHUNK_SUFFIX = ".dat"
SIDECAR_SUFFIX = ".meta.json"
CHUNK_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
TMP_PREFIX = ".tmp-"


class DNError(Exception):
    """Base class for data node errors surfaced over RPC."""

    code = "DN_ERROR"


class InvalidChunkIdError(DNError):
    code = "INVALID_CHUNK_ID"


class ChunkNotFoundError(DNError):
    code = "CHUNK_NOT_FOUND"


class ChecksumMismatchError(DNError):
    code = "CHECKSUM_MISMATCH"


class ChunkTooLargeError(DNError):
    code = "CHUNK_TOO_LARGE"


class InvalidChunkDataError(DNError):
    code = "INVALID_CHUNK_DATA"


@dataclass(frozen=True)
class ChunkMeta:
    chunk_id: str
    size: int
    checksum: str
    created: float

    def to_dict(self) -> dict:
        return {
            "chunk_id": self.chunk_id,
            "size": self.size,
            "checksum": self.checksum,
            "created": self.created,
        }


class DNStore:
    def __init__(
        self,
        data_dir: str,
        *,
        fsync: bool = True,
        max_chunk_bytes: int = MAX_CHUNK_BYTES,
        logger: logging.Logger | None = None,
    ) -> None:
        self.data_dir = data_dir
        self.chunks_dir = os.path.join(data_dir, "chunks")
        os.makedirs(self.chunks_dir, exist_ok=True)
        self.fsync = fsync
        self.max_chunk_bytes = int(max_chunk_bytes)
        self.logger = logger or logging.getLogger("dn.storage")
        self._lock = threading.RLock()
        self._chunks: dict[str, ChunkMeta] = {}
        self._closed = False
        self._recover()

    # ------------------------------------------------------------- recovery
    def _recover(self) -> None:
        with self._lock:
            self._chunks.clear()
            chunk_ids: list[str] = []
            for name in os.listdir(self.chunks_dir):
                path = os.path.join(self.chunks_dir, name)
                if not os.path.isfile(path):
                    continue
                if name.startswith(TMP_PREFIX):
                    self._remove(path)
                    self.logger.warning("removed stale temp file %s", name)
                    continue
                if name.endswith(SIDECAR_SUFFIX):
                    continue  # sidecars are checked after the chunk files
                if not name.endswith(CHUNK_SUFFIX):
                    self.logger.warning("ignoring unknown file %s", path)
                    continue
                chunk_id = name[: -len(CHUNK_SUFFIX)]
                try:
                    self._validate_chunk_id(chunk_id)
                except InvalidChunkIdError as exc:
                    self.logger.warning("ignoring invalid chunk file %s: %s", name, exc)
                    continue
                chunk_ids.append(chunk_id)

            for chunk_id in chunk_ids:
                self._index_chunk(chunk_id)

            # A sidecar without a chunk body is debris from an interrupted
            # delete; remove it. Sidecars rebuilt by _index_chunk survive.
            known = set(chunk_ids)
            for name in os.listdir(self.chunks_dir):
                if not name.endswith(SIDECAR_SUFFIX):
                    continue
                chunk_id = name[: -len(SIDECAR_SUFFIX)]
                if chunk_id not in known:
                    self._remove(os.path.join(self.chunks_dir, name))
                    self.logger.warning("removed orphan sidecar for %r", chunk_id)

            total = sum(meta.size for meta in self._chunks.values())
            self.logger.info(
                "recovered %s chunks (%s bytes) from %s",
                len(self._chunks), total, self.chunks_dir,
            )

    def _index_chunk(self, chunk_id: str) -> None:
        chunk_path = self._chunk_path(chunk_id)
        size = os.path.getsize(chunk_path)
        meta = self._read_sidecar(chunk_id)
        if meta is None or meta.size != size:
            checksum = self._checksum_file(chunk_path)
            meta = ChunkMeta(
                chunk_id=chunk_id,
                size=size,
                checksum=checksum,
                created=os.path.getmtime(chunk_path),
            )
            self._write_sidecar(meta)
            self.logger.warning(
                "rebuilt missing/inconsistent sidecar for %s (size=%s)", chunk_id, size
            )
        self._chunks[chunk_id] = meta

    # ------------------------------------------------------------------ ops
    def put_chunk(
        self,
        chunk_id: str,
        data: bytes,
        *,
        expect_checksum: str | None = None,
    ) -> dict:
        chunk_id = self._validate_chunk_id(chunk_id)
        if not isinstance(data, (bytes, bytearray)):
            raise InvalidChunkDataError("chunk data must be bytes")
        data = bytes(data)
        if len(data) > self.max_chunk_bytes:
            raise ChunkTooLargeError(
                f"chunk {chunk_id} is {len(data)} bytes, limit is {self.max_chunk_bytes}"
            )
        checksum = hashlib.sha256(data).hexdigest()
        if expect_checksum is not None:
            expected = str(expect_checksum).lower()
            if expected != checksum:
                raise ChecksumMismatchError(
                    f"checksum mismatch for {chunk_id}: "
                    f"client expected {expected}, computed {checksum}"
                )

        with self._lock:
            self._ensure_open()
            self._write_atomic(self._chunk_path(chunk_id), data)
            meta = ChunkMeta(chunk_id, len(data), checksum, time.time())
            self._write_sidecar(meta)
            self._chunks[chunk_id] = meta
            return meta.to_dict()

    def get_chunk(self, chunk_id: str) -> tuple[bytes, dict]:
        chunk_id = self._validate_chunk_id(chunk_id)
        with self._lock:
            meta = self._chunks.get(chunk_id)
            if meta is None:
                raise ChunkNotFoundError(f"no such chunk: {chunk_id}")
            try:
                with open(self._chunk_path(chunk_id), "rb") as fh:
                    data = fh.read()
            except FileNotFoundError as exc:
                self._chunks.pop(chunk_id, None)
                raise ChunkNotFoundError(f"chunk file vanished: {chunk_id}") from exc
            actual = hashlib.sha256(data).hexdigest()
            if actual != meta.checksum:
                raise ChecksumMismatchError(
                    f"stored chunk {chunk_id} is corrupt: "
                    f"expected {meta.checksum}, got {actual}"
                )
            return data, meta.to_dict()

    def verify_chunk(self, chunk_id: str) -> dict:
        """Recompute the on-disk checksum without raising on corruption."""
        chunk_id = self._validate_chunk_id(chunk_id)
        with self._lock:
            meta = self._chunks.get(chunk_id)
            if meta is None:
                return {
                    "chunk_id": chunk_id,
                    "present": False,
                    "ok": False,
                    "reason": "missing",
                    "expected": None,
                    "actual": None,
                    "size": 0,
                }
            path = self._chunk_path(chunk_id)
            if not os.path.exists(path):
                self._chunks.pop(chunk_id, None)
                return {
                    "chunk_id": chunk_id,
                    "present": False,
                    "ok": False,
                    "reason": "missing",
                    "expected": meta.checksum,
                    "actual": None,
                    "size": 0,
                }
            try:
                size = os.path.getsize(path)
                actual = self._checksum_file(path)
            except OSError as exc:
                return {
                    "chunk_id": chunk_id,
                    "present": False,
                    "ok": False,
                    "reason": f"unreadable: {exc}",
                    "expected": meta.checksum,
                    "actual": None,
                    "size": 0,
                }
            reason = None
            if size != meta.size:
                reason = "size_mismatch"
            elif actual != meta.checksum:
                reason = "checksum_mismatch"
            return {
                "chunk_id": chunk_id,
                "present": True,
                "ok": reason is None,
                "reason": reason,
                "expected": meta.checksum,
                "actual": actual,
                "size": size,
            }

    def delete_chunk(self, chunk_id: str) -> dict:
        chunk_id = self._validate_chunk_id(chunk_id)
        with self._lock:
            self._ensure_open()
            existed = self._chunks.pop(chunk_id, None) is not None
            self._remove(self._chunk_path(chunk_id))
            self._remove(self._sidecar_path(chunk_id))
            return {"chunk_id": chunk_id, "deleted": existed}

    def stat_chunk(self, chunk_id: str) -> dict:
        chunk_id = self._validate_chunk_id(chunk_id)
        with self._lock:
            meta = self._chunks.get(chunk_id)
            if meta is None:
                raise ChunkNotFoundError(f"no such chunk: {chunk_id}")
            return meta.to_dict()

    def list_chunks(self) -> dict:
        with self._lock:
            chunks = [self._chunks[cid].to_dict() for cid in sorted(self._chunks)]
            return {"count": len(chunks), "chunks": chunks}

    def inventory(self) -> dict:
        with self._lock:
            return {
                "count": len(self._chunks),
                "total_bytes": sum(meta.size for meta in self._chunks.values()),
                "chunks_dir": self.chunks_dir,
            }

    def close(self) -> None:
        with self._lock:
            self._closed = True

    # --------------------------------------------------------------- helpers
    @staticmethod
    def _validate_chunk_id(chunk_id: str) -> str:
        if not isinstance(chunk_id, str) or not CHUNK_ID_RE.match(chunk_id):
            raise InvalidChunkIdError(
                f"invalid chunk id: {chunk_id!r} "
                "(allowed: 1-128 chars of [A-Za-z0-9._-], must not start with a dot)"
            )
        return chunk_id

    def _chunk_path(self, chunk_id: str) -> str:
        return os.path.join(self.chunks_dir, chunk_id + CHUNK_SUFFIX)

    def _sidecar_path(self, chunk_id: str) -> str:
        return os.path.join(self.chunks_dir, chunk_id + SIDECAR_SUFFIX)

    def _read_sidecar(self, chunk_id: str) -> ChunkMeta | None:
        path = self._sidecar_path(chunk_id)
        try:
            with open(path, "r", encoding="utf-8") as fh:
                payload = json.load(fh)
            meta = ChunkMeta(
                chunk_id=str(payload["chunk_id"]),
                size=int(payload["size"]),
                checksum=str(payload["checksum"]),
                created=float(payload.get("created", 0.0)),
            )
        except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError):
            return None
        if meta.chunk_id != chunk_id or not re.fullmatch(r"[0-9a-f]{64}", meta.checksum):
            return None
        return meta

    def _write_sidecar(self, meta: ChunkMeta) -> None:
        payload = json.dumps(meta.to_dict(), ensure_ascii=False, indent=2).encode("utf-8")
        self._write_atomic(self._sidecar_path(meta.chunk_id), payload)

    def _write_atomic(self, target: str, data: bytes) -> None:
        directory = os.path.dirname(target)
        tmp = os.path.join(
            directory,
            f"{TMP_PREFIX}{os.getpid()}-{threading.get_ident()}-{uuid.uuid4().hex}.tmp",
        )
        try:
            with open(tmp, "wb") as fh:
                fh.write(data)
                fh.flush()
                if self.fsync:
                    os.fsync(fh.fileno())
            os.replace(tmp, target)
        except BaseException:
            self._remove(tmp)
            raise

    @staticmethod
    def _checksum_file(path: str) -> str:
        digest = hashlib.sha256()
        with open(path, "rb") as fh:
            for block in iter(lambda: fh.read(1024 * 1024), b""):
                digest.update(block)
        return digest.hexdigest()

    @staticmethod
    def _remove(path: str) -> None:
        try:
            os.remove(path)
        except FileNotFoundError:
            pass

    def _ensure_open(self) -> None:
        if self._closed:
            raise DNError("data node store is closed")
