"""Metadata store: in-memory namespace with WAL + snapshot durability.

The namespace is a tree of inodes. Directories own a ``parent_id -> {name:
inode_id}`` index, files carry ``size/version/chunks`` which later phases
(D8-D12) update through :meth:`MetadataStore.update`.

Every mutation becomes one WAL record; the record is the only thing that is
durable. On restart the snapshot is loaded and the remaining records are
replayed through :meth:`_apply_record`, which is shared with the live path so
that replay and normal execution cannot diverge.
"""
from __future__ import annotations

import logging
import os
import threading
import time
from dataclasses import dataclass, field
from typing import Any

from src.mds.persistence import (
    SNAPSHOT_VERSION,
    SnapshotError,
    WalLog,
    load_snapshot,
    save_snapshot,
)

ROOT_ID = 1
MAX_NAME_BYTES = 255
UPDATABLE_FIELDS = frozenset({"size", "version", "chunks", "mtime", "mode"})


class MetadataError(Exception):
    """Base class for namespace errors surfaced over RPC."""

    code = "METADATA_ERROR"


class InvalidPathError(MetadataError):
    code = "INVALID_PATH"


class NotFoundError(MetadataError):
    code = "NOT_FOUND"


class AlreadyExistsError(MetadataError):
    code = "ALREADY_EXISTS"


class NotADirectoryError(MetadataError):
    code = "NOT_A_DIRECTORY"


class IsADirectoryError(MetadataError):
    code = "IS_A_DIRECTORY"


class DirectoryNotEmptyError(MetadataError):
    code = "DIRECTORY_NOT_EMPTY"


class VersionConflictError(MetadataError):
    code = "VERSION_CONFLICT"


class PermissionDeniedError(MetadataError):
    code = "PERMISSION_DENIED"


@dataclass
class Inode:
    id: int
    name: str
    parent_id: int
    kind: str  # "dir" | "file"
    mode: int
    owner: str = "root"
    group: str = "root"
    size: int = 0
    version: int = 0
    mtime: float = field(default_factory=time.time)
    ctime: float = field(default_factory=time.time)
    chunks: list[dict] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "parent_id": self.parent_id,
            "kind": self.kind,
            "mode": self.mode,
            "owner": self.owner,
            "group": self.group,
            "size": self.size,
            "version": self.version,
            "mtime": self.mtime,
            "ctime": self.ctime,
            "chunks": self.chunks,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "Inode":
        try:
            kind = data["kind"]
            if kind not in ("dir", "file"):
                raise ValueError(f"invalid inode kind: {kind!r}")
            return cls(
                id=int(data["id"]),
                name=str(data.get("name", "")),
                parent_id=int(data.get("parent_id", 0)),
                kind=kind,
                mode=int(data.get("mode", 0o755 if kind == "dir" else 0o644)),
                owner=str(data.get("owner", "root")),
                group=str(data.get("group", "root")),
                size=int(data.get("size", 0)),
                version=int(data.get("version", 0)),
                mtime=float(data.get("mtime", 0.0)),
                ctime=float(data.get("ctime", 0.0)),
                chunks=list(data.get("chunks") or []),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise MetadataError(f"invalid inode record: {exc}") from exc


class MetadataStore:
    """Thread-safe namespace with WAL replay and checkpointing."""

    def __init__(
        self,
        data_dir: str,
        *,
        fsync: bool = True,
        checkpoint_every: int = 100,
        logger: logging.Logger | None = None,
    ) -> None:
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.snapshot_path = os.path.join(data_dir, "snapshot.json")
        self.wal_path = os.path.join(data_dir, "wal.log")
        self.checkpoint_every = checkpoint_every
        self.logger = logger or logging.getLogger("mds.metadata")

        self._lock = threading.RLock()
        self._inodes: dict[int, Inode] = {}
        self._children: dict[int, dict[str, int]] = {}
        self._replicas: dict[str, dict] = {}
        self._next_id = ROOT_ID + 1
        self._seq = 0
        self._ops_since_checkpoint = 0
        self._closed = False
        self._wal = WalLog(self.wal_path, fsync=fsync)
        self._load()

    # ------------------------------------------------------------- startup
    def _load(self) -> None:
        snapshot = load_snapshot(self.snapshot_path)
        if snapshot is not None:
            self._restore_snapshot(snapshot)
            self.logger.info(
                "loaded snapshot seq=%s inodes=%s", self._seq, len(self._inodes)
            )
        else:
            self._init_root()
            self.logger.info("no snapshot found, initialised an empty namespace")

        replayed = 0
        for record in self._wal.replay():
            seq = int(record.get("seq", 0))
            if seq <= self._seq:
                continue
            if seq != self._seq + 1:
                self.logger.warning(
                    "WAL sequence gap: expected %s, got %s", self._seq + 1, seq
                )
            try:
                self._apply_record(record)
            except MetadataError as exc:
                self.logger.error(
                    "skipping invalid WAL record seq=%s: %s", seq, exc
                )
                continue
            replayed += 1

        self._rebuild_replica_table()
        if replayed or snapshot is None:
            self.logger.info("replayed %s WAL records", replayed)
            self._checkpoint_locked()
        else:
            self.logger.info("no WAL records to replay")

    def _init_root(self) -> None:
        now = time.time()
        root = Inode(
            id=ROOT_ID, name="", parent_id=0, kind="dir", mode=0o755,
            owner="root", group="root", mtime=now, ctime=now,
        )
        self._inodes = {ROOT_ID: root}
        self._children = {ROOT_ID: {}}
        self._next_id = ROOT_ID + 1
        self._seq = 0

    def _restore_snapshot(self, data: dict) -> None:
        inodes = data.get("inodes")
        if not isinstance(inodes, list):
            raise SnapshotError("snapshot is missing the inode list")
        restored: dict[int, Inode] = {}
        for item in inodes:
            try:
                inode = Inode.from_dict(item)
            except MetadataError as exc:
                raise SnapshotError(f"invalid inode in snapshot: {exc}") from exc
            if inode.id in restored:
                raise SnapshotError(f"duplicate inode id {inode.id} in snapshot")
            restored[inode.id] = inode

        root = restored.get(ROOT_ID)
        if root is None or root.kind != "dir":
            raise SnapshotError("snapshot has no root directory")

        children: dict[int, dict[str, int]] = {}
        for inode in restored.values():
            children.setdefault(inode.id, {})
        for inode in restored.values():
            if inode.id == ROOT_ID:
                continue
            parent = restored.get(inode.parent_id)
            if parent is None or parent.kind != "dir":
                raise SnapshotError(
                    f"inode {inode.id} references missing parent {inode.parent_id}"
                )
            bucket = children[inode.parent_id]
            if inode.name in bucket:
                raise SnapshotError(
                    f"duplicate entry {inode.name!r} under inode {inode.parent_id}"
                )
            bucket[inode.name] = inode.id

        self._inodes = restored
        self._children = children
        self._next_id = max(restored) + 1
        if "next_inode_id" in data:
            self._next_id = max(self._next_id, int(data["next_inode_id"]))
        self._seq = int(data.get("seq", 0))

    # -------------------------------------------------------------- queries
    @staticmethod
    def normalize_path(path: Any) -> str:
        if not isinstance(path, str) or not path.startswith("/"):
            raise InvalidPathError(f"path must be an absolute string: {path!r}")
        parts: list[str] = []
        for part in path.split("/"):
            if part in ("", "."):
                continue
            if part == "..":
                raise InvalidPathError("'..' segments are not allowed")
            parts.append(part)
        return "/" + "/".join(parts)

    @staticmethod
    def _validate_name(name: str) -> None:
        if not name or name in (".", "..") or "/" in name:
            raise InvalidPathError(f"invalid file name: {name!r}")
        if len(name.encode("utf-8")) > MAX_NAME_BYTES:
            raise InvalidPathError(f"file name too long: {name!r}")

    def _lookup(self, norm: str) -> Inode:
        if norm == "/":
            return self._inodes[ROOT_ID]
        current = self._inodes[ROOT_ID]
        for part in norm.strip("/").split("/"):
            if current.kind != "dir":
                raise NotADirectoryError(f"not a directory: {norm}")
            child_id = self._children.get(current.id, {}).get(part)
            if child_id is None:
                raise NotFoundError(f"no such file or directory: {norm}")
            current = self._inodes[child_id]
        return current

    def _parent_of(self, norm: str) -> tuple[Inode, str]:
        if norm == "/":
            raise InvalidPathError("operation not allowed on the root directory")
        head, _, name = norm.rpartition("/")
        self._validate_name(name)
        parent = self._lookup(head or "/")
        if parent.kind != "dir":
            raise NotADirectoryError(f"not a directory: {head or '/'}")
        return parent, name

    @staticmethod
    def _normalize_identity(
        user: str = "root", groups: list[str] | tuple[str, ...] | str | None = None
    ) -> tuple[str, list[str]]:
        identity = str(user).strip() if user is not None else "root"
        if not identity:
            identity = "root"
        if groups is None:
            group_list = ["root"] if identity == "root" else [identity]
        elif isinstance(groups, str):
            group_list = [part.strip() for part in groups.split(",") if part.strip()]
        else:
            group_list = [str(part) for part in groups if str(part)]
        if identity not in group_list and identity == "root":
            group_list.append("root")
        return identity, group_list

    @staticmethod
    def _allows(inode: Inode, action: str, user: str, groups: list[str]) -> bool:
        if user == "root":
            return True
        if user == inode.owner:
            shift = 6
        elif inode.group in groups:
            shift = 3
        else:
            shift = 0
        need = {"read": 4, "write": 2, "execute": 1}[action]
        return ((int(inode.mode) >> shift) & 0o7 & need) == need

    def _require_ancestors_execute(
        self, inode: Inode, user: str, groups: list[str]
    ) -> None:
        parent_id = inode.parent_id
        while parent_id:
            parent = self._inodes.get(parent_id)
            if parent is None:
                break
            if not self._allows(parent, "execute", user, groups):
                raise PermissionDeniedError(
                    f"permission denied for {user!r}: execute required on "
                    f"directory {parent.name or '/'!r}"
                )
            parent_id = parent.parent_id

    def _require_access(
        self, inode: Inode, action: str, user: str, groups: list[str]
    ) -> None:
        self._require_ancestors_execute(inode, user, groups)
        if not self._allows(inode, action, user, groups):
            raise PermissionDeniedError(
                f"permission denied for {user!r}: {action} required on "
                f"{inode.name or '/'!r} (mode={oct(int(inode.mode))})"
            )

    def _require_dir_mutation(
        self, parent: Inode, user: str, groups: list[str]
    ) -> None:
        self._require_ancestors_execute(parent, user, groups)
        if not self._allows(parent, "write", user, groups) or not self._allows(
            parent, "execute", user, groups
        ):
            raise PermissionDeniedError(
                f"permission denied for {user!r}: write+execute required on "
                f"directory {parent.name or '/'!r} "
                f"(mode={oct(int(parent.mode))})"
            )

    def stat(self, path: str, user: str = "root", groups=None) -> dict:
        identity, group_list = self._normalize_identity(user, groups)
        with self._lock:
            norm = self.normalize_path(path)
            inode = self._lookup(norm)
            self._require_access(inode, "read", identity, group_list)
            return self._public(inode, path=norm)

    def check_open(
        self, path: str, mode: str, user: str = "root", groups=None
    ) -> dict:
        identity, group_list = self._normalize_identity(user, groups)
        with self._lock:
            norm = self.normalize_path(path)
            inode = self._lookup(norm)
            if inode.kind != "file":
                raise IsADirectoryError(f"not a regular file: {norm}")
            action = "write" if str(mode).lower() in ("w", "write") else "read"
            self._require_access(inode, action, identity, group_list)
            return self._public(inode, path=norm)

    def check_file_access(
        self,
        inode_id: int,
        action: str,
        user: str = "root",
        groups=None,
    ) -> dict:
        identity, group_list = self._normalize_identity(user, groups)
        with self._lock:
            inode = self._inodes.get(int(inode_id))
            if inode is None:
                raise NotFoundError(f"no such inode: {inode_id}")
            if not self._allows(inode, action, identity, group_list):
                raise PermissionDeniedError(
                    f"permission denied for {identity!r}: {action} required on "
                    f"{inode.name or '/'!r} (mode={oct(int(inode.mode))})"
                )
            return self._public(inode)

    def stat_by_id(self, inode_id: int) -> dict:
        with self._lock:
            try:
                iid = int(inode_id)
            except (TypeError, ValueError) as exc:
                raise MetadataError(f"invalid inode id: {inode_id!r}") from exc
            inode = self._inodes.get(iid)
            if inode is None:
                raise NotFoundError(f"no such inode: {inode_id}")
            return self._public(inode)

    def list_dir(self, path: str, user: str = "root", groups=None) -> dict:
        identity, group_list = self._normalize_identity(user, groups)
        with self._lock:
            norm = self.normalize_path(path)
            inode = self._lookup(norm)
            if inode.kind != "dir":
                raise NotADirectoryError(f"not a directory: {norm}")
            self._require_ancestors_execute(inode, identity, group_list)
            if not self._allows(inode, "read", identity, group_list) or not self._allows(
                inode, "execute", identity, group_list
            ):
                raise PermissionDeniedError(
                    f"permission denied for {identity!r}: read+execute required "
                    f"on directory {norm!r} (mode={oct(int(inode.mode))})"
                )
            prefix = "" if norm == "/" else norm
            entries = []
            for name, child_id in sorted(self._children.get(inode.id, {}).items()):
                entries.append(
                    self._public(self._inodes[child_id], path=f"{prefix}/{name}")
                )
            return {"path": norm, "entries": entries}

    @staticmethod
    def _copy_replica_entry(entry: dict) -> dict:
        copied = dict(entry)
        copied["replicas"] = list(entry.get("replicas") or [])
        copied["pending_replicas"] = list(entry.get("pending_replicas") or [])
        return copied

    def replica_table(self) -> dict:
        with self._lock:
            entries = [
                self._copy_replica_entry(self._replicas[cid])
                for cid in sorted(self._replicas)
            ]
            return {"count": len(entries), "chunks": entries}

    def get_replicas(self, chunk_id: str) -> dict:
        with self._lock:
            entry = self._replicas.get(str(chunk_id))
            if entry is None:
                raise NotFoundError(f"no replicas recorded for chunk: {chunk_id}")
            return self._copy_replica_entry(entry)

    def pending_repairs(self) -> list[dict]:
        with self._lock:
            return [
                self._copy_replica_entry(self._replicas[cid])
                for cid in sorted(self._replicas)
                if self._replicas[cid].get("pending_replicas")
            ]

    def mark_chunk_pending(self, chunk_id: str, dn_ids: list[str]) -> dict:
        """Move replica(s) out of the healthy list into pending_replicas."""
        with self._lock:
            entry = self._replicas.get(str(chunk_id))
            if entry is None:
                raise NotFoundError(f"no replicas recorded for chunk: {chunk_id}")
            inode = self._inodes.get(int(entry["inode_id"]))
            if inode is None:
                raise NotFoundError(
                    f"missing inode {entry['inode_id']} for chunk {chunk_id}"
                )
            targets: list[str] = []
            for item in dn_ids or []:
                text = str(item)
                if text and text not in targets:
                    targets.append(text)
            current_replicas = list(entry.get("replicas") or [])
            current_pending = list(entry.get("pending_replicas") or [])
            new_replicas = [
                dn_id for dn_id in current_replicas if dn_id not in targets
            ]
            new_pending = list(current_pending)
            for target in targets:
                if target not in new_replicas and target not in new_pending:
                    new_pending.append(target)
            if (
                new_replicas == current_replicas
                and new_pending == current_pending
            ):
                return self._copy_replica_entry(entry)

            new_chunks: list[dict] = []
            changed = False
            for chunk in inode.chunks or []:
                if isinstance(chunk, dict):
                    item = dict(chunk)
                    if item.get("chunk_id") == str(chunk_id):
                        item["replicas"] = new_replicas
                        if new_pending:
                            item["pending_replicas"] = new_pending
                        else:
                            item.pop("pending_replicas", None)
                        changed = True
                    new_chunks.append(item)
                else:
                    new_chunks.append(chunk)
            if not changed:
                raise NotFoundError(
                    f"chunk {chunk_id} not found in inode {inode.id}"
                )
            record = {
                "seq": self._seq + 1,
                "ts": time.time(),
                "op": "update",
                "id": inode.id,
                "fields": {"chunks": new_chunks, "mtime": inode.mtime},
            }
            self._apply_record(record)
            self._append(record)
            return self._copy_replica_entry(self._replicas[str(chunk_id)])

    def update_chunk_replicas(
        self,
        chunk_id: str,
        replicas: list[str],
        pending_replicas: list[str] | None = None,
    ) -> dict:
        """Persist a chunk's replica placement without changing file version."""
        with self._lock:
            entry = self._replicas.get(str(chunk_id))
            if entry is None:
                raise NotFoundError(f"no replicas recorded for chunk: {chunk_id}")
            inode = self._inodes.get(int(entry["inode_id"]))
            if inode is None:
                raise NotFoundError(f"missing inode {entry['inode_id']} for chunk {chunk_id}")
            if not isinstance(replicas, list) or not replicas:
                raise MetadataError("replicas must be a non-empty list")
            clean_replicas: list[str] = []
            for dn_id in replicas:
                text = str(dn_id)
                if text not in clean_replicas:
                    clean_replicas.append(text)
            clean_pending: list[str] = []
            for dn_id in pending_replicas or []:
                text = str(dn_id)
                if text not in clean_replicas and text not in clean_pending:
                    clean_pending.append(text)

            new_chunks: list[dict] = []
            changed = False
            for chunk in inode.chunks or []:
                if isinstance(chunk, dict):
                    item = dict(chunk)
                    if item.get("chunk_id") == str(chunk_id):
                        item["replicas"] = clean_replicas
                        if clean_pending:
                            item["pending_replicas"] = clean_pending
                        else:
                            item.pop("pending_replicas", None)
                        changed = True
                    new_chunks.append(item)
                else:
                    new_chunks.append(chunk)
            if not changed:
                raise NotFoundError(
                    f"chunk {chunk_id} not found in inode {inode.id}"
                )
            record = {
                "seq": self._seq + 1,
                "ts": time.time(),
                "op": "update",
                "id": inode.id,
                "fields": {"chunks": new_chunks, "mtime": inode.mtime},
            }
            self._apply_record(record)
            self._append(record)
            return self._copy_replica_entry(self._replicas[str(chunk_id)])

    @property
    def seq(self) -> int:
        with self._lock:
            return self._seq

    @property
    def inode_count(self) -> int:
        with self._lock:
            return len(self._inodes)

    # ------------------------------------------------------------ mutations
    def mkdir(
        self,
        path: str,
        mode: int = 0o755,
        *,
        user: str = "root",
        groups=None,
        group: str | None = None,
    ) -> dict:
        return self._create_node(
            path, "dir", mode, user=user, groups=groups, group=group
        )

    def create(
        self,
        path: str,
        mode: int = 0o644,
        *,
        user: str = "root",
        groups=None,
        group: str | None = None,
    ) -> dict:
        return self._create_node(
            path, "file", mode, user=user, groups=groups, group=group
        )

    def chmod(self, path: str, mode: int, user: str = "root", groups=None) -> dict:
        identity, group_list = self._normalize_identity(user, groups)
        with self._lock:
            self._ensure_open()
            norm = self.normalize_path(path)
            inode = self._lookup(norm)
            if identity != "root" and inode.owner != identity:
                raise PermissionDeniedError(
                    f"permission denied for {identity!r}: only owner/root can chmod {norm!r}"
                )
            self._require_ancestors_execute(inode, identity, group_list)
            try:
                new_mode = int(mode)
            except (TypeError, ValueError) as exc:
                raise MetadataError(f"invalid mode: {mode!r}") from exc
            if not 0 <= new_mode <= 0o7777:
                raise MetadataError(f"mode out of range: {oct(new_mode)}")
            record = {
                "seq": self._seq + 1,
                "ts": time.time(),
                "op": "update",
                "id": inode.id,
                "fields": {"mode": new_mode},
            }
            self._apply_record(record)
            self._append(record)
            return self._public(inode, path=norm)

    def _create_node(
        self,
        path: str,
        kind: str,
        mode: int,
        *,
        user: str = "root",
        groups=None,
        group: str | None = None,
    ) -> dict:
        identity, group_list = self._normalize_identity(user, groups)
        with self._lock:
            self._ensure_open()
            norm = self.normalize_path(path)
            parent, name = self._parent_of(norm)
            self._require_dir_mutation(parent, identity, group_list)
            if name in self._children.get(parent.id, {}):
                raise AlreadyExistsError(f"already exists: {norm}")
            owner = identity
            group_name = (
                str(group)
                if group
                else (group_list[0] if group_list else owner)
            )
            now = time.time()
            inode = Inode(
                id=self._next_id,
                name=name,
                parent_id=parent.id,
                kind=kind,
                mode=int(mode),
                owner=owner,
                group=group_name,
                mtime=now,
                ctime=now,
            )
            record = {
                "seq": self._seq + 1,
                "ts": now,
                "op": "mkdir" if kind == "dir" else "create",
                "inode": inode.to_dict(),
            }
            self._next_id += 1
            self._apply_record(record)
            self._append(record)
            return self._public(inode, path=norm)

    def delete(self, path: str, user: str = "root", groups=None) -> dict:
        identity, group_list = self._normalize_identity(user, groups)
        with self._lock:
            self._ensure_open()
            norm = self.normalize_path(path)
            if norm == "/":
                raise InvalidPathError("cannot delete the root directory")
            inode = self._lookup(norm)
            parent = self._inodes.get(inode.parent_id)
            if parent is None:
                raise MetadataError(f"missing parent directory for {norm}")
            self._require_dir_mutation(parent, identity, group_list)
            if inode.kind == "dir" and self._children.get(inode.id):
                raise DirectoryNotEmptyError(f"directory not empty: {norm}")
            record = {
                "seq": self._seq + 1,
                "ts": time.time(),
                "op": "delete",
                "id": inode.id,
                "parent_id": inode.parent_id,
                "name": inode.name,
            }
            self._apply_record(record)
            self._append(record)
            return {"deleted": norm, "id": inode.id, "kind": inode.kind}

    def update(self, inode_id: int, fields: dict) -> dict:
        """Apply whitelisted attribute changes to a regular file.

        Used by ``commit_write`` in D10; version numbers may not decrease.
        """
        with self._lock:
            self._ensure_open()
            inode = self._inodes.get(int(inode_id))
            if inode is None:
                raise NotFoundError(f"no such inode: {inode_id}")
            if inode.kind != "file":
                raise IsADirectoryError(f"not a regular file: inode {inode_id}")
            if not isinstance(fields, dict):
                raise MetadataError("fields must be an object")

            clean: dict[str, Any] = {
                key: value
                for key, value in fields.items()
                if key in UPDATABLE_FIELDS
            }
            if not clean:
                raise MetadataError("no updatable fields supplied")
            if "version" in clean:
                clean["version"] = int(clean["version"])
                if clean["version"] < inode.version:
                    raise MetadataError(
                        f"version must not decrease ({inode.version} -> {clean['version']})"
                    )
            if "size" in clean:
                clean["size"] = int(clean["size"])
                if clean["size"] < 0:
                    raise MetadataError("size must be non-negative")
            if "mode" in clean:
                clean["mode"] = int(clean["mode"])
            if "chunks" in clean and not isinstance(clean["chunks"], list):
                raise MetadataError("chunks must be a list")
            clean.setdefault("mtime", time.time())

            record = {
                "seq": self._seq + 1,
                "ts": time.time(),
                "op": "update",
                "id": inode.id,
                "fields": clean,
            }
            self._apply_record(record)
            self._append(record)
            return self._public(inode)

    # ----------------------------------------------------------- durability
    def checkpoint(self) -> dict:
        with self._lock:
            self._ensure_open()
            self._checkpoint_locked()
            return {
                "seq": self._seq,
                "inodes": len(self._inodes),
                "snapshot": self.snapshot_path,
            }

    def _checkpoint_locked(self) -> None:
        payload = {
            "version": SNAPSHOT_VERSION,
            "seq": self._seq,
            "next_inode_id": self._next_id,
            "inodes": [self._inodes[i].to_dict() for i in sorted(self._inodes)],
        }
        save_snapshot(self.snapshot_path, payload)
        self._wal.reset()
        self._ops_since_checkpoint = 0
        self.logger.info(
            "checkpoint written: seq=%s inodes=%s", self._seq, len(self._inodes)
        )

    def _append(self, record: dict) -> None:
        self._wal.append(record)
        self._ops_since_checkpoint += 1
        if self.checkpoint_every and self._ops_since_checkpoint >= self.checkpoint_every:
            self._checkpoint_locked()

    def _apply_record(self, record: dict) -> None:
        op = record.get("op")
        seq = int(record.get("seq", 0))
        if op in ("mkdir", "create"):
            inode = Inode.from_dict(record.get("inode") or {})
            if inode.id in self._inodes:
                raise MetadataError(f"duplicate inode id {inode.id}")
            parent = self._inodes.get(inode.parent_id)
            if parent is None or parent.kind != "dir":
                raise MetadataError(
                    f"missing parent {inode.parent_id} for inode {inode.id}"
                )
            bucket = self._children.setdefault(inode.parent_id, {})
            if inode.name in bucket:
                raise MetadataError(
                    f"duplicate entry {inode.name!r} under inode {inode.parent_id}"
                )
            self._inodes[inode.id] = inode
            bucket[inode.name] = inode.id
            self._children.setdefault(inode.id, {})
            self._next_id = max(self._next_id, inode.id + 1)
        elif op == "delete":
            inode = self._inodes.get(int(record.get("id", 0)))
            if inode is None:
                raise MetadataError(f"delete of missing inode {record.get('id')}")
            self._children.get(inode.parent_id, {}).pop(inode.name, None)
            self._children.pop(inode.id, None)
            del self._inodes[inode.id]
            self._drop_replicas_for_inode(inode.id)
        elif op == "update":
            inode = self._inodes.get(int(record.get("id", 0)))
            if inode is None:
                raise MetadataError(f"update of missing inode {record.get('id')}")
            for key, value in (record.get("fields") or {}).items():
                if key in UPDATABLE_FIELDS:
                    setattr(inode, key, value)
            self._sync_replicas_for_inode(inode)
        else:
            raise MetadataError(f"unknown WAL operation: {op!r}")
        self._seq = max(self._seq, seq)

    def _rebuild_replica_table(self) -> None:
        self._replicas = {}
        for inode in self._inodes.values():
            if inode.kind == "file":
                self._sync_replicas_for_inode(inode)

    def _drop_replicas_for_inode(self, inode_id: int) -> None:
        stale = [
            chunk_id
            for chunk_id, entry in self._replicas.items()
            if int(entry.get("inode_id", 0)) == int(inode_id)
        ]
        for chunk_id in stale:
            del self._replicas[chunk_id]

    def _sync_replicas_for_inode(self, inode: Inode) -> None:
        self._drop_replicas_for_inode(inode.id)
        if inode.kind != "file":
            return
        for chunk in inode.chunks or []:
            if not isinstance(chunk, dict):
                continue
            chunk_id = chunk.get("chunk_id")
            if not isinstance(chunk_id, str) or not chunk_id:
                continue
            replicas = [str(item) for item in (chunk.get("replicas") or [])]
            pending: list[str] = []
            for item in chunk.get("pending_replicas") or []:
                text = str(item)
                if text not in replicas and text not in pending:
                    pending.append(text)
            self._replicas[chunk_id] = {
                "chunk_id": chunk_id,
                "inode_id": inode.id,
                "version": inode.version,
                "index": chunk.get("index"),
                "size": chunk.get("size"),
                "checksum": chunk.get("checksum"),
                "primary": replicas[0] if replicas else None,
                "replicas": replicas,
                "pending_replicas": pending,
                "state": "degraded" if pending else "healthy",
            }

    def _ensure_open(self) -> None:
        if self._closed:
            raise MetadataError("metadata store is closed")

    def simulate_crash(self) -> None:
        """Drop the WAL handle without checkpointing (used by recovery tests)."""
        with self._lock:
            self._wal.close()
            self._closed = True

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            if self._ops_since_checkpoint > 0 or not os.path.exists(self.snapshot_path):
                self._checkpoint_locked()
            self._wal.close()
            self._closed = True

    # ------------------------------------------------------------- helpers
    @staticmethod
    def _public(inode: Inode, path: str | None = None) -> dict:
        result = {
            "id": inode.id,
            "name": inode.name,
            "parent_id": inode.parent_id,
            "kind": inode.kind,
            "mode": inode.mode,
            "owner": inode.owner,
            "group": inode.group,
            "size": inode.size,
            "version": inode.version,
            "mtime": inode.mtime,
            "ctime": inode.ctime,
            "chunks": list(inode.chunks) if inode.kind == "file" else [],
        }
        if path is not None:
            result["path"] = path
        return result

    def dump(self) -> dict:
        """Deterministic view of the namespace, used by the tests."""
        with self._lock:
            return {
                "seq": self._seq,
                "next_inode_id": self._next_id,
                "inodes": [self._inodes[i].to_dict() for i in sorted(self._inodes)],
            }
