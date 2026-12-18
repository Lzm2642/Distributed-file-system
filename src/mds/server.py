"""Metadata server entry point.

D2-D3 scope: expose the namespace over RPC (mkdir/create/delete/stat/list)
backed by a WAL + snapshot store, so that metadata survives a restart.
D8-D9 scope: replica table inspection (replica_table / get_replicas).
D10 scope: per-file read/write leases (open/renew_lease/release_lease),
conflict reporting with LEASE_BUSY + retry_after, lease expiry sweeping and
commit_write which atomically bumps the file version and releases the write
lease.
D11 scope: client invalidation endpoint registry and push invalidation on
commit_write / file delete.
"""
from __future__ import annotations

import argparse
import logging
import os
import time

from src.common.config import (
    DEFAULT_HOST,
    HEARTBEAT_INTERVAL,
    HEARTBEAT_MISS_LIMIT,
    INVALIDATE_TIMEOUT,
    LEASE_TTL_SECONDS,
    LOG_DIR,
    MDS_DATA_DIR,
    MDS_PORT,
    REPAIR_TIMEOUT,
)
from src.common.logutil import setup_logging
from src.mds.clients import ClientRegistry
from src.mds.leases import LeaseManager, normalize_mode
from src.mds.membership import DNMonitor
from src.mds.metadata import (
    IsADirectoryError,
    MetadataError,
    MetadataStore,
    VersionConflictError,
)
from src.mds.repair import RepairManager
from src.rpc.client import RPCClient
from src.rpc.fault import FaultConfig
from src.rpc.server import RPCServer


def build_server(
    host: str,
    port: int,
    *,
    store: MetadataStore | None = None,
    data_dir: str | None = None,
    fault: FaultConfig | None = None,
    lease_manager: LeaseManager | None = None,
    lease_ttl: float | None = None,
    client_registry: ClientRegistry | None = None,
    invalidate_timeout: float = INVALIDATE_TIMEOUT,
    dn_monitor: DNMonitor | None = None,
    heartbeat_interval: float = HEARTBEAT_INTERVAL,
    heartbeat_miss_limit: int = HEARTBEAT_MISS_LIMIT,
    repair_manager: RepairManager | None = None,
    repair_timeout: float = REPAIR_TIMEOUT,
) -> RPCServer:
    if store is None:
        store = MetadataStore(data_dir or MDS_DATA_DIR)
    data_root = getattr(store, "data_dir", None)
    leases = lease_manager or LeaseManager(
        LEASE_TTL_SECONDS if lease_ttl is None else lease_ttl,
        logger=logging.getLogger("mds.leases"),
        state_path=(
            os.path.join(data_root, "leases.json") if data_root else None
        ),
    )
    registry = client_registry or ClientRegistry(logger=logging.getLogger("mds.clients"))
    monitor = dn_monitor or DNMonitor(
        interval=heartbeat_interval,
        miss_limit=heartbeat_miss_limit,
        logger=logging.getLogger("mds.dns"),
    )
    repairer = repair_manager or RepairManager(
        store,
        monitor,
        timeout=repair_timeout,
        logger=logging.getLogger("mds.repair"),
    )
    server = RPCServer("mds", host, port, fault=fault or FaultConfig.from_env())
    server.store = store  # exposed for tests and the shutdown path
    server.leases = leases
    server.clients = registry
    server.dn_monitor = monitor
    server.repair = repairer
    leases.start_sweeper()
    monitor.start()
    server.add_shutdown_hook(leases.stop_sweeper)
    server.add_shutdown_hook(monitor.stop)

    def broadcast_invalidate(
        *, file_id: int | None, path: str | None, version: int | None
    ) -> dict:
        targets = registry.snapshot()
        notified: list[dict] = []
        failed: list[dict] = []
        for target in targets:
            client = RPCClient(
                f"mds.invalidate->{target['client_id']}",
                target["host"],
                target["port"],
                timeout=float(invalidate_timeout),
            )
            try:
                reply = client.call(
                    "invalidate",
                    file_id=file_id,
                    path=path,
                    version=version,
                )
                if isinstance(reply, dict) and reply.get("accepted"):
                    notified.append(
                        {
                            "client_id": target["client_id"],
                            "evicted": int(reply.get("evicted") or 0),
                        }
                    )
                else:
                    failed.append(
                        {
                            "client_id": target["client_id"],
                            "error": f"invalidate rejected: {reply!r}",
                        }
                    )
            except Exception as exc:  # noqa: BLE001 - push failures fall back to validation/TTL
                failed.append(
                    {"client_id": target["client_id"], "error": str(exc)}
                )
                server.logger.warning(
                    "invalidate push to %s at %s:%s failed: %s",
                    target["client_id"], target["host"], target["port"], exc,
                )
            finally:
                client.close()
        server.logger.info(
            "invalidation broadcast file_id=%s version=%s notified=%s failed=%s",
            file_id, version, len(notified), len(failed),
        )
        return {"notified": notified, "failed": failed}

    @server.method
    def ping():
        return {
            "role": "mds",
            "pid": os.getpid(),
            "time": time.time(),
            "seq": store.seq,
            "inodes": store.inode_count,
            "clients": registry.list_clients()["count"],
        }

    @server.method
    def echo(text=""):
        return {"text": text, "pid": os.getpid()}

    @server.method
    def stat(path, user="root", groups=None):
        return store.stat(path, user=user, groups=groups)

    @server.method
    def mkdir(path, mode=0o755, group=None, user="root", groups=None):
        return store.mkdir(
            path, mode, user=user, groups=groups, group=group
        )

    @server.method
    def create(path, mode=0o644, group=None, user="root", groups=None):
        return store.create(
            path, mode, user=user, groups=groups, group=group
        )

    @server.method
    def delete(path, user="root", groups=None):
        result = store.delete(path, user=user, groups=groups)
        if result.get("kind") == "file":
            result["invalidations"] = broadcast_invalidate(
                file_id=int(result["id"]), path=path, version=None
            )
        return result

    @server.method(name="list")
    def list_dir(path="/", user="root", groups=None):
        return store.list_dir(path, user=user, groups=groups)

    @server.method
    def chmod(path, mode, user="root", groups=None):
        return store.chmod(path, mode, user=user, groups=groups)

    @server.method
    def update(inode_id, fields):
        return store.update(inode_id, fields)

    @server.method
    def replica_table():
        return store.replica_table()

    @server.method
    def get_replicas(chunk_id):
        return store.get_replicas(chunk_id)

    @server.method
    def checkpoint():
        return store.checkpoint()

    @server.method
    def open(
        path,
        mode="r",
        client_id="anonymous",
        ttl=None,
        user="root",
        groups=None,
    ):
        lease_mode = normalize_mode(mode)
        initial = store.check_open(
            path, lease_mode, user=user, groups=groups
        )
        lease = leases.acquire(
            int(initial["id"]), lease_mode, owner=str(client_id), ttl=ttl
        )
        try:
            info = store.stat_by_id(int(initial["id"]))
            info["path"] = initial.get("path", path)
        except BaseException:
            leases.release(lease["lease_id"], owner=str(client_id))
            raise
        server.logger.info(
            "open path=%s inode=%s mode=%s owner=%s user=%s lease=%s version=%s",
            info.get("path", path), info["id"], lease["mode"],
            client_id, user, lease["lease_id"], info["version"],
        )
        return {
            "path": info.get("path", path),
            "inode": info,
            "version": info["version"],
            "chunk_replicas": info.get("chunks", []),
            "lease": lease,
        }

    @server.method
    def renew_lease(lease_id, client_id=None, ttl=None):
        return leases.renew(lease_id, owner=client_id, ttl=ttl)

    @server.method
    def release_lease(lease_id, client_id=None):
        return leases.release(lease_id, owner=client_id)

    @server.method
    def list_leases(inode_id=None):
        return leases.list_leases(inode_id)

    @server.method
    def sweep_leases():
        return leases.sweep_expired()

    @server.method
    def commit_write(
        file_id,
        version,
        chunks,
        lease_id=None,
        client_id=None,
        user="root",
        groups=None,
    ):
        inode_id = int(file_id)
        new_version = int(version)
        leases.require_write(lease_id, inode_id=inode_id, owner=client_id)
        info = store.stat_by_id(inode_id)
        if info["kind"] != "file":
            raise IsADirectoryError(f"not a regular file: inode {inode_id}")
        store.check_file_access(
            inode_id, "write", user=user, groups=groups
        )
        expected = int(info["version"]) + 1
        if new_version != expected:
            raise VersionConflictError(
                f"version conflict for inode {inode_id}: current version is "
                f"{info['version']}, expected commit version {expected}, got {new_version}"
            )
        if not isinstance(chunks, list):
            raise MetadataError("chunks must be a list")
        total_size = 0
        degraded_chunks = 0
        for position, chunk in enumerate(chunks):
            if not isinstance(chunk, dict):
                raise MetadataError(f"chunk {position} must be an object")
            try:
                chunk_size = int(chunk.get("size", 0))
            except (TypeError, ValueError) as exc:
                raise MetadataError(
                    f"chunk {position} has an invalid size: {chunk.get('size')!r}"
                ) from exc
            if chunk_size < 0:
                raise MetadataError(f"chunk {position} size must be non-negative")
            pending = chunk.get("pending_replicas")
            if pending is not None and not isinstance(pending, list):
                raise MetadataError(
                    f"chunk {position} pending_replicas must be a list"
                )
            if pending:
                degraded_chunks += 1
            total_size += chunk_size

        result = store.update(
            inode_id,
            {"size": total_size, "version": new_version, "chunks": chunks},
        )
        leases.release(lease_id, owner=client_id)
        invalidations = broadcast_invalidate(
            file_id=inode_id, path=None, version=new_version
        )
        result["lease_released"] = True
        result["invalidations"] = invalidations
        result["degraded"] = degraded_chunks > 0
        result["degraded_chunks"] = degraded_chunks
        server.logger.info(
            "commit_write inode=%s version=%s size=%s chunks=%s degraded=%s "
            "notified=%s",
            inode_id, new_version, total_size, len(chunks), degraded_chunks,
            len(invalidations["notified"]),
        )
        return result

    @server.method
    def register_client(client_id, host, port):
        return registry.register(client_id, host, port)

    @server.method
    def unregister_client(client_id):
        return registry.unregister(client_id)

    @server.method
    def list_clients():
        return registry.list_clients()

    @server.method
    def heartbeat_dn(dn_id, host=None, port=None, chunks=None, total_bytes=None):
        state = monitor.heartbeat(
            dn_id,
            host=host,
            port=port,
            chunks=chunks,
            total_bytes=total_bytes,
        )
        return {
            "ok": True,
            "dn_id": state["dn_id"],
            "status": state["status"],
            "needs_report": state["needs_report"],
            "misses": state["misses"],
            "server_time": time.time(),
        }

    @server.method
    def report_chunks(dn_id, chunks):
        if not isinstance(chunks, list):
            raise MetadataError("chunks must be a list")
        reported_map: dict[str, dict] = {}
        for item in chunks:
            if not isinstance(item, dict):
                continue
            chunk_id = item.get("chunk_id")
            if isinstance(chunk_id, str) and chunk_id:
                reported_map[chunk_id] = {
                    "chunk_id": chunk_id,
                    "size": item.get("size"),
                    "checksum": item.get("checksum"),
                }
        monitor.mark_reported(dn_id, list(reported_map.values()))

        table = store.replica_table()["chunks"]
        expected_entries = [
            entry
            for entry in table
            if dn_id in (entry.get("replicas") or [])
            or dn_id in (entry.get("pending_replicas") or [])
        ]
        expected_ids = {entry["chunk_id"] for entry in expected_entries}
        reported_ids = set(reported_map)
        missing = sorted(expected_ids - reported_ids)
        extra = sorted(reported_ids - expected_ids)
        mismatches: list[dict] = []
        for entry in expected_entries:
            reported = reported_map.get(entry["chunk_id"])
            if reported is None:
                continue
            if (
                reported.get("checksum")
                and entry.get("checksum")
                and str(reported["checksum"]).lower()
                != str(entry["checksum"]).lower()
            ):
                mismatches.append(
                    {
                        "chunk_id": entry["chunk_id"],
                        "expected": entry["checksum"],
                        "reported": reported["checksum"],
                    }
                )
        summary = {
            "reported": len(reported_map),
            "expected": len(expected_ids),
            "missing": missing,
            "extra": extra,
            "checksum_mismatches": mismatches,
        }
        server.logger.info(
            "report_chunks dn=%s reported=%s expected=%s missing=%s extra=%s "
            "mismatches=%s",
            dn_id, len(reported_map), len(expected_ids), len(missing),
            len(extra), len(mismatches),
        )
        for chunk_id in missing:
            repairer.mark_bad_replica(
                chunk_id,
                dn_id,
                "missing",
                source="report_chunks",
            )
        for item in mismatches:
            repairer.mark_bad_replica(
                item["chunk_id"],
                dn_id,
                "checksum_mismatch",
                expected=item["expected"],
                actual=item["reported"],
                source="report_chunks",
            )
        repairs = repairer.reconcile()
        return {
            "dn_id": dn_id,
            "reported": len(reported_map),
            "expected": len(expected_ids),
            "missing": missing,
            "extra": extra,
            "checksum_mismatches": mismatches,
            "summary": summary,
            "repairs": repairs,
        }

    @server.method
    def dn_status(dn_id=None):
        snapshot = monitor.snapshot()
        if dn_id is None:
            return snapshot
        record = snapshot["dns"].get(str(dn_id))
        if record is None:
            return {"dn_id": str(dn_id), "status": "unknown"}
        return record

    @server.method
    def pending_repairs():
        return repairer.pending()

    @server.method
    def repair_now(scrub=True):
        if scrub:
            return repairer.scrub()
        return repairer.reconcile()

    @server.method
    def scrub_chunks():
        return repairer.scrub()

    @server.method
    def repair_history(limit=100):
        return repairer.history(limit)

    @server.method
    def report_bad_replica(chunk_id, dn_id, reason=""):
        mark_info = repairer.mark_bad_replica(
            chunk_id,
            dn_id,
            reason or "detected_bad_replica",
            source="read_path",
        )
        repairs = repairer.reconcile()
        server.logger.warning(
            "report_bad_replica chunk=%s dn=%s reason=%s marked=%s "
            "repaired=%s pending=%s",
            chunk_id, dn_id, reason, mark_info.get("marked"),
            len(repairs.get("repaired") or []), repairs.get("pending_count"),
        )
        return {
            "chunk_id": chunk_id,
            "dn_id": dn_id,
            "reason": reason,
            "marked": bool(mark_info.get("marked")),
            "repairs": repairs,
        }

    return server


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="DFS metadata server")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=MDS_PORT)
    parser.add_argument("--data-dir", default=MDS_DATA_DIR)
    parser.add_argument("--log-dir", default=LOG_DIR)
    args = parser.parse_args(argv)

    logger = setup_logging("mds", log_dir=args.log_dir)
    server = build_server(args.host, args.port, data_dir=args.data_dir)
    logger.info(
        "MDS starting on %s:%s (pid=%s) data_dir=%s",
        args.host, args.port, os.getpid(), args.data_dir,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("MDS interrupted, shutting down")
    finally:
        server.stop()
        try:
            server.store.checkpoint()
        except Exception:  # noqa: BLE001 - shutdown must not mask the exit reason
            logger.exception("final checkpoint failed")
        server.store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
