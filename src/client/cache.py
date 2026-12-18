"""Client-side file cache: memory copy plus disk mirror under ``cache/<ver>/``.

Layout for one client cache root::

    <root>/v<version>/inode-<inode_id>.bin      # cached file bytes
    <root>/v<version>/inode-<inode_id>.json     # path/version/size/checksum/cached_at

Every lookup receives the metadata version fetched from the MDS during
``open``. The cache only hits when the inode and version match, the entry is
within its TTL and (for disk entries) the checksum still verifies. Invalidation
pushed by the MDS removes memory entries and every disk version of the inode.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import threading
import time
import uuid
from collections import OrderedDict

from src.common.config import CACHE_CAPACITY, CACHE_TTL_SECONDS


class ClientCache:
    def __init__(
        self,
        root_dir: str,
        *,
        ttl: float = CACHE_TTL_SECONDS,
        capacity: int | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.root_dir = root_dir
        self.ttl = max(float(ttl), 0.0)
        self.capacity = max(
            int(CACHE_CAPACITY if capacity is None else capacity), 1
        )
        self.logger = logger or logging.getLogger("client.cache")
        self._lock = threading.RLock()
        self._memory: OrderedDict[str, dict] = OrderedDict()
        self._stats = {
            "hits": 0,
            "misses": 0,
            "memory_hits": 0,
            "disk_hits": 0,
            "stores": 0,
            "disk_stores": 0,
            "evictions": 0,
            "ttl_evictions": 0,
            "lru_evictions": 0,
            "invalidations": 0,
            "invalidations_evicted": 0,
        }
        try:
            os.makedirs(self.root_dir, exist_ok=True)
        except OSError as exc:
            self.logger.warning(
                "cannot create cache directory %s: %s", self.root_dir, exc
            )

    # --------------------------------------------------------------- reporting
    def stats(self) -> dict:
        with self._lock:
            result = dict(self._stats)
            total = result["hits"] + result["misses"]
            result["hit_rate"] = (result["hits"] / total) if total else 0.0
            result["memory_entries"] = len(self._memory)
            result["cache_dir"] = self.root_dir
            result["ttl"] = self.ttl
            result["capacity"] = self.capacity
            return result

    # ------------------------------------------------------------------ paths
    def _disk_paths(self, version: int, inode_id: int) -> tuple[str, str]:
        directory = os.path.join(self.root_dir, f"v{int(version)}")
        base = os.path.join(directory, f"inode-{int(inode_id)}")
        return base + ".json", base + ".bin"

    @staticmethod
    def _write_atomic(target: str, data: bytes) -> None:
        directory = os.path.dirname(target)
        os.makedirs(directory, exist_ok=True)
        tmp = (
            f"{target}.tmp-{os.getpid()}-{threading.get_ident()}-"
            f"{uuid.uuid4().hex}"
        )
        try:
            with open(tmp, "wb") as fh:
                fh.write(data)
                fh.flush()
            os.replace(tmp, target)
        except BaseException:
            try:
                os.remove(tmp)
            except FileNotFoundError:
                pass
            raise

    def _delete_disk_entry(self, inode_id: int, version: int) -> bool:
        meta_path, bin_path = self._disk_paths(version, inode_id)
        removed = False
        for path in (meta_path, bin_path):
            try:
                os.remove(path)
                removed = True
            except FileNotFoundError:
                pass
            except OSError as exc:
                self.logger.warning("cannot remove cache file %s: %s", path, exc)
        return removed

    def _disk_versions_for_inode(
        self, inode_id: int, *, exclude_version: int | None = None
    ) -> list[int]:
        versions: list[int] = []
        try:
            names = os.listdir(self.root_dir)
        except OSError:
            return versions
        for name in names:
            if not name.startswith("v"):
                continue
            try:
                version = int(name[1:])
            except ValueError:
                continue
            if exclude_version is not None and version == exclude_version:
                continue
            meta_path, bin_path = self._disk_paths(version, inode_id)
            if os.path.exists(meta_path) or os.path.exists(bin_path):
                versions.append(version)
        return sorted(versions)

    def _rmdir_if_empty(self, version: int) -> None:
        try:
            os.rmdir(os.path.join(self.root_dir, f"v{int(version)}"))
        except OSError:
            pass

    def _enforce_capacity_locked(self, *, protect_path: str | None = None) -> None:
        while len(self._memory) > self.capacity:
            victim_path, victim = self._memory.popitem(last=False)
            if victim_path == protect_path and len(self._memory) == 0:
                self._memory[victim_path] = victim
                break
            self._stats["lru_evictions"] += 1
            self._stats["evictions"] += 1
            self._delete_disk_all_versions(int(victim["inode_id"]))
            self.logger.info(
                "LRU evicted cache entry path=%s inode=%s version=%s",
                victim_path, victim.get("inode_id"), victim.get("version"),
            )

    def _delete_disk_all_versions(self, inode_id: int) -> int:
        removed = 0
        try:
            names = os.listdir(self.root_dir)
        except OSError:
            return 0
        for name in names:
            if not name.startswith("v"):
                continue
            directory = os.path.join(self.root_dir, name)
            if not os.path.isdir(directory):
                continue
            try:
                version = int(name[1:])
            except ValueError:
                continue
            if self._delete_disk_entry(inode_id, version):
                removed += 1
            self._rmdir_if_empty(version)
        return removed

    def _cleanup_old_versions(self, inode_id: int, keep_version: int) -> None:
        try:
            names = os.listdir(self.root_dir)
        except OSError:
            return
        for name in names:
            if not name.startswith("v"):
                continue
            try:
                version = int(name[1:])
            except ValueError:
                continue
            if version == keep_version:
                continue
            directory = os.path.join(self.root_dir, name)
            if not os.path.isdir(directory):
                continue
            self._delete_disk_entry(inode_id, version)
            self._rmdir_if_empty(version)

    # ------------------------------------------------------------------ lookup
    def lookup(
        self, path: str, inode_id: int, version: int
    ) -> tuple[bytes | None, str | None, str | None]:
        """Return ``(data, source, miss_reason)``.

        On a hit ``source`` is ``"memory"`` or ``"disk"``. On a miss ``data``
        and ``source`` are ``None`` and ``miss_reason`` explains why.
        """
        path = str(path)
        inode_id = int(inode_id)
        version = int(version)
        now = time.time()
        reason: str | None = None
        with self._lock:
            entry = self._memory.get(path)
            if entry is not None:
                if int(entry["inode_id"]) != inode_id or int(entry["version"]) != version:
                    del self._memory[path]
                    self._delete_disk_entry(entry["inode_id"], entry["version"])
                    self._stats["evictions"] += 1
                    reason = "version_mismatch"
                elif self.ttl <= 0 or (now - float(entry["cached_at"])) > self.ttl:
                    del self._memory[path]
                    self._delete_disk_entry(entry["inode_id"], entry["version"])
                    self._stats["evictions"] += 1
                    self._stats["ttl_evictions"] += 1
                    reason = "ttl_expired"
                else:
                    self._memory.move_to_end(path)
                    self._stats["hits"] += 1
                    self._stats["memory_hits"] += 1
                    return bytes(entry["data"]), "memory", None

            meta_path, bin_path = self._disk_paths(version, inode_id)
            if not os.path.exists(meta_path):
                stale_versions = self._disk_versions_for_inode(
                    inode_id, exclude_version=version
                )
                if stale_versions:
                    for stale_version in stale_versions:
                        self._delete_disk_entry(inode_id, stale_version)
                        self._rmdir_if_empty(stale_version)
                        self._stats["evictions"] += 1
                    if reason is None:
                        reason = "version_mismatch"
                self._stats["misses"] += 1
                return None, None, reason or "cold"

            try:
                with open(meta_path, "r", encoding="utf-8") as fh:
                    meta = json.load(fh)
                if not isinstance(meta, dict):
                    raise ValueError("metadata is not an object")
                if (
                    int(meta["inode_id"]) != inode_id
                    or int(meta["version"]) != version
                    or str(meta["path"]) != path
                ):
                    raise ValueError("metadata does not match the requested file")
                with open(bin_path, "rb") as fh:
                    data = fh.read()
                size = int(meta["size"])
                checksum = str(meta["checksum"])
                cached_at = float(meta["cached_at"])
                if len(data) != size:
                    raise ValueError(
                        f"size mismatch (meta {size}, file {len(data)})"
                    )
                if hashlib.sha256(data).hexdigest() != checksum:
                    raise ValueError("checksum mismatch")
            except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
                self._delete_disk_entry(inode_id, version)
                self._stats["evictions"] += 1
                self._stats["misses"] += 1
                self.logger.warning(
                    "discarding invalid disk cache inode=%s version=%s: %s",
                    inode_id, version, exc,
                )
                return None, None, "corrupt_cache"

            if self.ttl <= 0 or (now - cached_at) > self.ttl:
                self._delete_disk_entry(inode_id, version)
                self._stats["evictions"] += 1
                self._stats["ttl_evictions"] += 1
                self._stats["misses"] += 1
                return None, None, "ttl_expired"

            self._memory[path] = {
                "path": path,
                "inode_id": inode_id,
                "version": version,
                "size": size,
                "checksum": checksum,
                "cached_at": cached_at,
                "data": data,
            }
            self._memory.move_to_end(path)
            self._enforce_capacity_locked(protect_path=path)
            self._stats["hits"] += 1
            self._stats["disk_hits"] += 1
            return data, "disk", None

    # -------------------------------------------------------------------- store
    def store(self, path: str, inode_id: int, version: int, data: bytes) -> dict:
        path = str(path)
        inode_id = int(inode_id)
        version = int(version)
        data = bytes(data)
        now = time.time()
        checksum = hashlib.sha256(data).hexdigest()
        entry = {
            "path": path,
            "inode_id": inode_id,
            "version": version,
            "size": len(data),
            "checksum": checksum,
            "cached_at": now,
            "data": data,
        }
        with self._lock:
            self._memory[path] = entry
            self._memory.move_to_end(path)
            self._stats["stores"] += 1
            try:
                self._cleanup_old_versions(inode_id, version)
                meta_path, bin_path = self._disk_paths(version, inode_id)
                self._write_atomic(bin_path, data)
                meta = {
                    key: entry[key]
                    for key in (
                        "path", "inode_id", "version", "size", "checksum", "cached_at"
                    )
                }
                self._write_atomic(
                    meta_path,
                    json.dumps(meta, ensure_ascii=False, separators=(",", ":")).encode(
                        "utf-8"
                    ),
                )
                self._stats["disk_stores"] += 1
            except OSError as exc:
                self.logger.warning(
                    "failed to persist cache entry inode=%s version=%s: %s",
                    inode_id, version, exc,
                )
            self._enforce_capacity_locked(protect_path=path)
        return entry

    # ------------------------------------------------------------ invalidation
    def invalidate(
        self, *, inode_id: int | None = None, path: str | None = None
    ) -> int:
        with self._lock:
            memory_removed = 0
            if path is not None:
                canonical = str(path)
                entry = self._memory.get(canonical)
                if entry is not None and (
                    inode_id is None or int(entry["inode_id"]) == int(inode_id)
                ):
                    del self._memory[canonical]
                    memory_removed += 1
            if inode_id is not None:
                target = int(inode_id)
                for key, entry in list(self._memory.items()):
                    if int(entry["inode_id"]) == target:
                        del self._memory[key]
                        memory_removed += 1
                disk_removed = self._delete_disk_all_versions(target)
            else:
                disk_removed = 0
            evicted = memory_removed + disk_removed
            self._stats["invalidations"] += 1
            self._stats["invalidations_evicted"] += evicted
            self._stats["evictions"] += memory_removed
            if evicted:
                self.logger.info(
                    "cache invalidated inode=%s path=%s evicted=%s (disk=%s)",
                    inode_id, path, evicted, disk_removed,
                )
            return evicted
