"""High-level DFS client: metadata through the MDS, chunk data through the DNs.

D5 scope: namespace + chunk operations.
D8-D9 scope: dual-replica write pipeline (client -> primary -> secondary),
per-chunk replica acks, rollback on partial writes.
D10 scope: per-file read/write leases acquired through ``open`` with automatic
retry on ``LEASE_BUSY`` (bounded by ``retry_after`` / lease wait timeout),
periodic renewal for long writes and ``commit_write`` for version+1 commits.
D11 scope: local memory + disk cache under ``cache/<ver>/...``, version check
on every read via ``open``, push invalidation listener registered with the MDS
and TTL fallback, plus cache hit/miss logging.
"""
from __future__ import annotations

import base64
import hashlib
import logging
import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, wait
from typing import Any

from src.client.cache import ClientCache
from src.common.config import (
    CACHE_DIR,
    CACHE_TTL_SECONDS,
    CHUNK_SIZE,
    DEFAULT_HOST,
    DEFAULT_REPLICATION,
    DN_PORTS,
    LEASE_RETRY_POLL,
    LEASE_RETRY_TIMEOUT,
    LEASE_TTL_SECONDS,
    LOG_DIR,
    MDS_PORT,
    PARALLEL_WORKERS,
    RPC_TIMEOUT,
)
from src.common.errors import (
    RPCConnectionError,
    RPCTimeoutError,
    RemoteError,
)
from src.common.oplog import OperationLog
from src.rpc.client import RPCClient
from src.rpc.server import RPCServer


class ClientError(Exception):
    """Client-side validation or availability error (not raised by a peer)."""

    def __init__(self, message: str, *, code: str = "CLIENT_ERROR") -> None:
        super().__init__(message)
        self.code = code

    def __str__(self) -> str:
        return f"[{self.code}] {self.args[0]}"


class DFSClient:
    def __init__(
        self,
        *,
        host: str = DEFAULT_HOST,
        mds_port: int = MDS_PORT,
        dn_ports: dict[str, int] | None = None,
        client_name: str = "client-cli",
        timeout: float = RPC_TIMEOUT,
        log_dir: str = LOG_DIR,
        chunk_size: int = CHUNK_SIZE,
        replicas: int = DEFAULT_REPLICATION,
        cache_dir: str | None = None,
        cache_ttl: float | None = None,
        cache_capacity: int | None = None,
        parallel_workers: int = PARALLEL_WORKERS,
        user: str = "root",
        groups: list[str] | tuple[str, ...] | str | None = None,
        group: str | None = None,
        client_id: str | None = None,
        lease_ttl: float | None = None,
        lease_wait_timeout: float = LEASE_RETRY_TIMEOUT,
        register_push: bool = True,
    ) -> None:
        self.host = host
        self.mds_port = int(mds_port)
        self.dn_ports = {k: int(v) for k, v in (dn_ports or DN_PORTS).items()}
        if not self.dn_ports:
            raise ClientError("at least one data node must be configured", code="CONFIG_ERROR")
        self.replicas = max(1, min(int(replicas), len(self.dn_ports)))
        self.client_name = client_name
        self.client_id = client_id or (
            f"{client_name}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        )
        self.chunk_size = max(1, int(chunk_size))
        self.timeout = timeout
        self.oplog = OperationLog(client_name, log_dir=log_dir)
        self._log = logging.getLogger(f"client.{client_name}")
        self._mds = RPCClient(
            f"{client_name}.mds", host, self.mds_port, timeout=timeout
        )
        self._dn_clients: list[RPCClient] = []
        self._dn_local = threading.local()
        self._executor: ThreadPoolExecutor | None = None
        self._lock = threading.Lock()
        self._closed = False
        self.io_workers = max(int(parallel_workers), 1)
        self.user = str(user).strip() if user else "root"
        if not self.user:
            self.user = "root"
        if groups is None:
            self.groups = ["root"] if self.user == "root" else [self.user]
        elif isinstance(groups, str):
            self.groups = [
                part.strip() for part in groups.split(",") if part.strip()
            ]
        else:
            self.groups = [str(part) for part in groups if str(part)]
        self.primary_group = str(group) if group else (
            self.groups[0] if self.groups else self.user
        )

        self.cache_ttl = max(
            float(CACHE_TTL_SECONDS if cache_ttl is None else cache_ttl), 0.0
        )
        cache_root = cache_dir or os.path.join(CACHE_DIR, client_name)
        self.cache = ClientCache(
            cache_root,
            ttl=self.cache_ttl,
            capacity=cache_capacity,
            logger=self._log,
        )
        self.lease_ttl = lease_ttl
        self.lease_wait_timeout = max(float(lease_wait_timeout), 0.0)
        self.register_push = bool(register_push)
        self._register_lock = threading.Lock()
        self._registered = False
        self._invalidation_server: RPCServer | None = None

    def _identity(self) -> dict:
        return {"user": self.user, "groups": self.groups}

    # ------------------------------------------------------------ lifecycle
    def __enter__(self) -> "DFSClient":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            executor = self._executor
            self._executor = None
        if executor is not None:
            executor.shutdown(wait=True, cancel_futures=True)
        with self._lock:
            clients = [self._mds, *self._dn_clients]
            self._dn_clients.clear()
            server = self._invalidation_server
            self._invalidation_server = None
            registered = self._registered
            self._registered = False
        if registered:
            try:
                self._mds.call(
                    "unregister_client",
                    client_id=self.client_id,
                    timeout=0.5,
                )
            except Exception:  # noqa: BLE001 - best effort during shutdown
                pass
        if server is not None:
            try:
                server.stop()
            except Exception:  # noqa: BLE001 - shutdown must continue
                self._log.exception("failed to stop invalidation listener")
        for client in clients:
            client.close()
        stats = self.cache.stats()
        self._log.info(
            "cache summary client=%s hits=%s misses=%s hit_rate=%.3f "
            "invalidations=%s lru_evictions=%s memory_entries=%s/%s dir=%s",
            self.client_id,
            stats["hits"],
            stats["misses"],
            stats["hit_rate"],
            stats["invalidations"],
            stats["lru_evictions"],
            stats["memory_entries"],
            stats["capacity"],
            stats["cache_dir"],
        )

    def cache_stats(self) -> dict:
        return self.cache.stats()

    # -------------------------------------------------------------- helpers
    def _dn(self, dn_id: str) -> RPCClient:
        if dn_id not in self.dn_ports:
            raise ClientError(f"unknown data node: {dn_id}", code="UNKNOWN_DN")
        local = getattr(self._dn_local, "clients", None)
        if local is None:
            local = {}
            self._dn_local.clients = local
        client = local.get(dn_id)
        if client is not None:
            return client
        with self._lock:
            if self._closed:
                raise ClientError("client is closed", code="CLIENT_CLOSED")
            client = RPCClient(
                f"{self.client_name}.{dn_id}",
                self.host,
                self.dn_ports[dn_id],
                timeout=self.timeout,
            )
            local[dn_id] = client
            self._dn_clients.append(client)
            return client

    def _get_executor(self) -> ThreadPoolExecutor:
        with self._lock:
            if self._closed:
                raise ClientError("client is closed", code="CLIENT_CLOSED")
            if self._executor is None:
                self._executor = ThreadPoolExecutor(
                    max_workers=self.io_workers,
                    thread_name_prefix=f"{self.client_name}-io",
                )
            return self._executor

    def _run_parallel(self, func, items: list):
        if not items:
            return []
        if self.io_workers <= 1 or len(items) <= 1:
            return [func(item) for item in items]
        executor = self._get_executor()
        futures = [executor.submit(func, item) for item in items]
        try:
            return [future.result() for future in futures]
        except BaseException:
            for future in futures:
                future.cancel()
            for future in futures:
                if not future.done():
                    try:
                        future.result()
                    except BaseException:
                        pass
            raise

    def _place_chunk(self, inode_id: int, index: int) -> list[str]:
        """Deterministic replica placement.

        The first entry is the primary and the remaining entries form the
        replication pipeline in order (secondary, tertiary, ...).
        """
        ids = sorted(self.dn_ports)
        count = len(ids)
        start = (int(inode_id) + int(index)) % count
        rotated = ids[start:] + ids[:start]
        return rotated[: self.replicas]

    def _pipeline_hops(self, replicas: list[str]) -> list[dict]:
        return [
            {"dn_id": dn_id, "host": self.host, "port": self.dn_ports[dn_id]}
            for dn_id in replicas[1:]
        ]

    def _record(self, op: str, path: str, version: int | None, result: str, **detail) -> None:
        self.oplog.record(op=op, path=path, version=version, result=result, **detail)

    @staticmethod
    def _error_result(exc: BaseException) -> str:
        code = getattr(exc, "code", None) or type(exc).__name__
        return f"ERROR:{code}: {exc}"

    def _ensure_registered(self) -> None:
        if not self.register_push or self._registered:
            return
        with self._register_lock:
            if self._registered or self._closed:
                return
            server = self._invalidation_server
            if server is None:
                server = RPCServer(
                    f"{self.client_name}.invalidate", self.host, 0
                )

                @server.method
                def invalidate(file_id=None, path=None, version=None):
                    evicted = self.cache.invalidate(
                        inode_id=file_id, path=path
                    )
                    self._log.info(
                        "cache invalidate received file_id=%s version=%s evicted=%s",
                        file_id, version, evicted,
                    )
                    return {
                        "accepted": True,
                        "file_id": file_id,
                        "path": path,
                        "version": version,
                        "evicted": evicted,
                    }

                server.start()
                self._invalidation_server = server
            try:
                self._mds.call(
                    "register_client",
                    client_id=self.client_id,
                    host=self.host,
                    port=server.port,
                )
            except Exception as exc:  # noqa: BLE001 - push is best effort
                self._log.warning(
                    "failed to register invalidation endpoint: %s", exc
                )
                return
            self._registered = True

    def _open_once(self, path: str, mode: str) -> dict:
        try:
            return self._mds.call(
                "open",
                path=path,
                mode=mode,
                client_id=self.client_id,
                ttl=self.lease_ttl,
                user=self.user,
                groups=self.groups,
            )
        except RemoteError as exc:
            if exc.code == "IsADirectoryError":
                raise ClientError(
                    f"not a regular file: {path}", code="IS_A_DIRECTORY"
                ) from exc
            raise

    def _open_with_retry(self, path: str, mode: str) -> dict:
        deadline = time.monotonic() + self.lease_wait_timeout
        while True:
            try:
                return self._open_once(path, mode)
            except RemoteError as exc:
                if exc.code != "LEASE_BUSY":
                    raise
                now = time.monotonic()
                if now >= deadline:
                    raise
                retry_after = None
                details = getattr(exc, "details", None)
                if isinstance(details, dict):
                    retry_after = details.get("retry_after")
                delay = LEASE_RETRY_POLL
                if isinstance(retry_after, (int, float)) and retry_after > 0:
                    delay = min(max(float(retry_after), 0.01), 0.1)
                time.sleep(min(delay, max(0.0, deadline - now)))

    def _release_lease(self, lease: dict | None) -> None:
        if not isinstance(lease, dict):
            return
        lease_id = lease.get("lease_id")
        if not lease_id:
            return
        try:
            self._mds.call(
                "release_lease", lease_id=lease_id, client_id=self.client_id
            )
        except Exception as exc:  # noqa: BLE001 - lease will expire on its own
            self._log.debug("release_lease %s failed: %s", lease_id, exc)

    def _report_bad_replica(self, chunk_id: str, dn_id: str, reason: str) -> dict | None:
        try:
            result = self._mds.call(
                "report_bad_replica",
                chunk_id=chunk_id,
                dn_id=dn_id,
                reason=reason,
            )
            self._log.warning(
                "reported bad replica chunk=%s dn=%s to MDS: %s",
                chunk_id, dn_id, result,
            )
            return result
        except Exception as exc:  # noqa: BLE001 - read fallback still works
            self._log.debug(
                "report_bad_replica failed chunk=%s dn=%s: %s",
                chunk_id, dn_id, exc,
            )
            return None

    def _fetch_chunk(self, chunk: dict) -> bytes:
        chunk_id = chunk["chunk_id"]
        problems: list[str] = []
        for dn_id in chunk.get("replicas") or []:
            try:
                reply = self._dn(dn_id).call("get_chunk", chunk_id=chunk_id)
            except RemoteError as exc:
                if exc.code == "ChecksumMismatchError":
                    self._report_bad_replica(
                        chunk_id, dn_id, f"checksum_mismatch: {exc}"
                    )
                problems.append(f"{dn_id}: {exc}")
                continue
            except Exception as exc:  # noqa: BLE001 - try the next replica
                problems.append(f"{dn_id}: {exc}")
                continue
            try:
                payload = base64.b64decode(reply["data"], validate=True)
            except (KeyError, ValueError) as exc:
                problems.append(f"{dn_id}: bad reply ({exc})")
                continue
            checksum = hashlib.sha256(payload).hexdigest()
            if checksum != chunk.get("checksum") or len(payload) != int(chunk.get("size", -1)):
                problems.append(
                    f"{dn_id}: checksum/size mismatch "
                    f"(expected {chunk.get('checksum')}, got {checksum})"
                )
                self._report_bad_replica(
                    chunk_id,
                    dn_id,
                    f"replica_reply_mismatch: expected {chunk.get('checksum')}, got {checksum}",
                )
                continue
            return payload
        raise ClientError(
            f"cannot read chunk {chunk_id} from any replica: {'; '.join(problems)}",
            code="CHUNK_UNAVAILABLE",
        )

    def _delete_chunk_copies(self, chunks: list[dict]) -> None:
        for chunk in chunks or []:
            for dn_id in chunk.get("replicas") or []:
                try:
                    self._dn(dn_id).call("delete_chunk", chunk_id=chunk["chunk_id"])
                except Exception as exc:  # noqa: BLE001 - garbage collection is best effort
                    self._log.warning(
                        "failed to delete chunk %s on %s: %s",
                        chunk.get("chunk_id"), dn_id, exc,
                    )

    # ---------------------------------------------------------- namespace
    def mkdir(self, path: str, mode: int = 0o755) -> dict:
        try:
            result = self._mds.call(
                "mkdir",
                path=path,
                mode=mode,
                group=self.primary_group,
                user=self.user,
                groups=self.groups,
            )
        except Exception as exc:
            self._record("mkdir", path, None, self._error_result(exc))
            raise
        self._record(
            "mkdir", path, None, "OK",
            inode=result["id"], mode=result.get("mode"),
            owner=result.get("owner"), group=result.get("group"),
        )
        return result

    def touch(self, path: str, mode: int = 0o644) -> dict:
        """Idempotent create: returns the existing file or creates an empty one."""
        created = False
        try:
            try:
                existing = self._mds.call(
                    "stat", path=path, user=self.user, groups=self.groups
                )
            except RemoteError as exc:
                if exc.code != "NotFoundError":
                    raise
                existing = None
            if existing is not None:
                if existing["kind"] != "file":
                    raise ClientError(f"not a regular file: {path}", code="IS_A_DIRECTORY")
                result = existing
            else:
                result = self._mds.call(
                    "create",
                    path=path,
                    mode=mode,
                    group=self.primary_group,
                    user=self.user,
                    groups=self.groups,
                )
                created = True
        except Exception as exc:
            self._record("touch", path, None, self._error_result(exc))
            raise
        self._record(
            "touch", path, result["version"], "OK",
            inode=result["id"], size=result["size"], created=created,
            owner=result.get("owner"), group=result.get("group"),
        )
        return result

    def chmod(self, path: str, mode: int) -> dict:
        try:
            result = self._mds.call(
                "chmod",
                path=path,
                mode=int(mode),
                user=self.user,
                groups=self.groups,
            )
        except Exception as exc:
            self._record("chmod", path, None, self._error_result(exc))
            raise
        self._record(
            "chmod", path, result["version"], "OK",
            inode=result["id"], mode=result.get("mode"),
        )
        return result

    def ls(self, path: str = "/") -> dict:
        try:
            result = self._mds.call(
                "list", path=path, user=self.user, groups=self.groups
            )
        except Exception as exc:
            self._record("ls", path, None, self._error_result(exc))
            raise
        self._record("ls", path, None, "OK", entries=len(result["entries"]))
        return result

    def stat(self, path: str) -> dict:
        try:
            result = self._mds.call(
                "stat", path=path, user=self.user, groups=self.groups
            )
        except Exception as exc:
            self._record("stat", path, None, self._error_result(exc))
            raise
        self._record(
            "stat", path, result["version"], "OK",
            inode=result["id"], kind=result["kind"], size=result["size"],
            owner=result.get("owner"), group=result.get("group"),
            mode=result.get("mode"),
        )
        return result

    def rm(self, path: str) -> dict:
        target = None
        removed_chunks: list[dict] = []
        try:
            try:
                target = self._mds.call(
                    "stat", path=path, user=self.user, groups=self.groups
                )
            except RemoteError as exc:
                if exc.code != "NotFoundError":
                    raise
            result = self._mds.call(
                "delete", path=path, user=self.user, groups=self.groups
            )
            if target is not None and target["kind"] == "file":
                removed_chunks = target.get("chunks") or []
        except Exception as exc:
            self._record("rm", path, None, self._error_result(exc))
            raise
        if target is not None and target.get("kind") == "file" and not self._registered:
            self.cache.invalidate(inode_id=int(target["id"]), path=path)
        self._delete_chunk_copies(removed_chunks)
        chunk_copies = sum(
            len(chunk.get("replicas") or []) for chunk in removed_chunks
        )
        self._record(
            "rm", path, target["version"] if target else None, "OK",
            inode=target["id"] if target else None,
            kind=result["kind"],
            chunks=len(removed_chunks),
            chunk_copies=chunk_copies,
            notified=len((result.get("invalidations") or {}).get("notified") or []),
            invalidation_failed=len(
                (result.get("invalidations") or {}).get("failed") or []
            ),
        )
        return result

    # ---------------------------------------------------------------- data
    def write(self, path: str, data: bytes | str) -> dict:
        """Create or overwrite *path* under an exclusive write lease."""
        if isinstance(data, str):
            data = data.encode("utf-8")
        data = bytes(data)
        uploaded: list[dict] = []
        lease: dict | None = None
        lease_id_used: str | None = None
        commit_attempted = False
        try:
            self._ensure_registered()
            try:
                existing = self._mds.call(
                    "stat", path=path, user=self.user, groups=self.groups
                )
            except RemoteError as exc:
                if exc.code != "NotFoundError":
                    raise
                try:
                    self._mds.call(
                        "create",
                        path=path,
                        mode=0o644,
                        group=self.primary_group,
                        user=self.user,
                        groups=self.groups,
                    )
                except RemoteError as create_exc:
                    if create_exc.code != "AlreadyExistsError":
                        raise
                existing = None
            if existing is not None and existing["kind"] != "file":
                raise ClientError(f"not a regular file: {path}", code="IS_A_DIRECTORY")

            opened = self._open_with_retry(path, "w")
            lease = opened["lease"]
            lease_id_used = lease.get("lease_id")
            info = opened["inode"]
            inode_id = int(info["id"])
            old_chunks = info.get("chunks") or []
            new_version = int(info["version"]) + 1
            lease_ttl = float(lease.get("ttl") or LEASE_TTL_SECONDS)
            last_renew = time.monotonic()

            pieces = (
                [data[i : i + self.chunk_size] for i in range(0, len(data), self.chunk_size)]
                if data
                else []
            )
            specs: list[dict] = []
            for index, piece in enumerate(pieces):
                checksum = hashlib.sha256(piece).hexdigest()
                chunk_id = f"c{inode_id}-v{new_version}-i{index}"
                replicas = self._place_chunk(inode_id, index)
                payload = base64.b64encode(piece).decode("ascii")
                uploaded.append({"chunk_id": chunk_id, "replicas": replicas})
                specs.append(
                    {
                        "index": index,
                        "piece": piece,
                        "checksum": checksum,
                        "chunk_id": chunk_id,
                        "replicas": replicas,
                        "payload": payload,
                    }
                )

            def upload_one(spec: dict) -> dict:
                primary = spec["replicas"][0]
                chunk_id = spec["chunk_id"]
                replicas = spec["replicas"]
                degraded_chunk = False
                try:
                    reply = self._dn(primary).call(
                        "put_chunk",
                        chunk_id=chunk_id,
                        data=spec["payload"],
                        checksum=spec["checksum"],
                        pipeline=self._pipeline_hops(replicas),
                    )
                except RemoteError as exc:
                    if exc.code != "ReplicationError" or len(replicas) <= 1:
                        raise
                    degraded_chunk = True
                    self._log.warning(
                        "replication failed for chunk %s; degrading to primary "
                        "%s only: %s",
                        chunk_id, primary, exc,
                    )
                    reply = self._dn(primary).call(
                        "put_chunk",
                        chunk_id=chunk_id,
                        data=spec["payload"],
                        checksum=spec["checksum"],
                        pipeline=[],
                    )
                acked = list((reply or {}).get("replicas") or [])
                expected_acked = [primary] if degraded_chunk else replicas
                if acked != expected_acked:
                    raise ClientError(
                        f"incomplete replica acknowledgement for chunk {chunk_id}: "
                        f"expected {expected_acked}, got {acked}",
                        code="REPLICA_ACK_INCOMPLETE",
                    )
                pending_targets = [
                    dn_id for dn_id in replicas if dn_id not in acked
                ]
                chunk_meta = {
                    "index": spec["index"],
                    "chunk_id": chunk_id,
                    "size": len(spec["piece"]),
                    "checksum": spec["checksum"],
                    "replicas": acked,
                }
                if pending_targets:
                    chunk_meta["pending_replicas"] = pending_targets
                return chunk_meta

            def maybe_renew() -> None:
                nonlocal lease, last_renew
                if (
                    lease is not None
                    and time.monotonic() - last_renew >= lease_ttl / 2.0
                ):
                    lease = self._mds.call(
                        "renew_lease",
                        lease_id=lease["lease_id"],
                        client_id=self.client_id,
                    )
                    last_renew = time.monotonic()

            if self.io_workers <= 1 or len(specs) <= 1:
                new_chunks = []
                for spec in specs:
                    new_chunks.append(upload_one(spec))
                    maybe_renew()
            else:
                executor = self._get_executor()
                futures = {
                    executor.submit(upload_one, spec): index
                    for index, spec in enumerate(specs)
                }
                results: list[dict | None] = [None] * len(specs)
                pending_futures = set(futures)
                try:
                    while pending_futures:
                        done, pending_futures = wait(
                            pending_futures,
                            timeout=max(0.05, min(lease_ttl / 4.0, 0.5)),
                        )
                        for future in done:
                            results[futures[future]] = future.result()
                        if pending_futures:
                            maybe_renew()
                except BaseException:
                    for future in futures:
                        future.cancel()
                    for future in futures:
                        if not future.done():
                            try:
                                future.result()
                            except BaseException:
                                pass
                    raise
                new_chunks = [item for item in results if item is not None]
            maybe_renew()
            degraded_chunks = sum(
                1 for chunk in new_chunks if chunk.get("pending_replicas")
            )

            commit_attempted = True
            result = self._mds.call(
                "commit_write",
                file_id=inode_id,
                version=new_version,
                chunks=new_chunks,
                lease_id=lease["lease_id"],
                client_id=self.client_id,
                user=self.user,
                groups=self.groups,
            )
            lease = None
        except Exception as exc:
            transport_ambiguous = commit_attempted and isinstance(
                exc, (RPCConnectionError, RPCTimeoutError)
            )
            if transport_ambiguous:
                self._log.warning(
                    "commit_write outcome unknown for %s; keeping uploaded "
                    "chunks to avoid corrupting a possible commit: %s",
                    path, exc,
                )
            else:
                self._delete_chunk_copies(uploaded)
            if lease is not None:
                self._release_lease(lease)
                lease = None
            self._record("write", path, None, self._error_result(exc))
            raise

        if not self._registered:
            self.cache.invalidate(inode_id=inode_id)
        self._delete_chunk_copies(old_chunks)
        invalidation = result.get("invalidations") if isinstance(result, dict) else None
        notified = 0
        invalidation_failed = 0
        if isinstance(invalidation, dict):
            notified = len(invalidation.get("notified") or [])
            invalidation_failed = len(invalidation.get("failed") or [])
        self._record(
            "write", path, new_version, "OK",
            inode=inode_id,
            lease_id=lease_id_used,
            user=self.user,
            bytes=len(data), chunks=len(new_chunks), replicas=self.replicas,
            parallel_workers=self.io_workers,
            notified=notified, invalidation_failed=invalidation_failed,
            degraded=degraded_chunks > 0, pending_repairs=degraded_chunks,
        )
        return result

    def read(self, path: str) -> bytes:
        lease: dict | None = None
        try:
            self._ensure_registered()
            opened = self._open_with_retry(path, "r")
            lease = opened["lease"]
            info = opened["inode"]
            canonical = opened.get("path") or info.get("path") or path
            inode_id = int(info["id"])
            version = int(info["version"])
            cache_state = "miss"
            cache_source = "dn"
            reason: str | None = None
            data, source, reason = self.cache.lookup(
                canonical, inode_id, version
            )
            if data is not None:
                cache_state = "hit"
                cache_source = source or "memory"
                chunks_count = len(info.get("chunks") or [])
                self._log.info(
                    "cache hit path=%s inode=%s version=%s source=%s",
                    canonical, inode_id, version, cache_source,
                )
            else:
                chunks = sorted(
                    info.get("chunks") or [], key=lambda item: int(item["index"])
                )
                parts = self._run_parallel(self._fetch_chunk, chunks)
                data = b"".join(parts)
                if len(data) != int(info["size"]):
                    raise ClientError(
                        f"size mismatch for {path}: metadata says {info['size']}, got {len(data)}",
                        code="SIZE_MISMATCH",
                    )
                self.cache.store(canonical, inode_id, version, data)
                chunks_count = len(parts)
                self._log.info(
                    "cache miss path=%s inode=%s version=%s reason=%s (loaded from DN)",
                    canonical, inode_id, version, reason,
                )
            self._release_lease(lease)
            lease = None
        except Exception as exc:
            if lease is not None:
                self._release_lease(lease)
            self._record("read", path, None, self._error_result(exc))
            raise
        stats = self.cache.stats()
        self._record(
            "read", path, info["version"], "OK",
            inode=info["id"],
            user=self.user,
            bytes=len(data),
            chunks=chunks_count,
            parallel_workers=self.io_workers,
            cache=cache_state,
            cache_source=cache_source,
            cache_reason=reason,
            cache_hits=stats["hits"],
            cache_misses=stats["misses"],
            cache_hit_rate=round(stats["hit_rate"], 3),
            cache_memory_hits=stats["memory_hits"],
            cache_disk_hits=stats["disk_hits"],
            cache_stores=stats["stores"],
            cache_lru_evictions=stats["lru_evictions"],
        )
        return data
