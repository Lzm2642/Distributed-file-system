"""Data node entry point.

D4 scope: chunk storage with SHA-256 checksums, exposed over RPC.
D8-D9 scope: primary -> secondary write pipeline with per-hop fsync acks.

Chunk bodies travel as base64 strings because the RPC layer speaks JSON:

    put_chunk(chunk_id, data, checksum=None, pipeline=None) -> metadata + ack
    get_chunk(chunk_id)                       -> metadata + base64 data
    delete_chunk(chunk_id) / list_chunks() / stat_chunk(chunk_id) / inventory()

``pipeline`` is an optional list of next hops ``{"dn_id", "host", "port"}``.
The primary stores its local copy first, forwards to the next hop and only
acknowledges its caller after every downstream node has fsync'ed and acked. If
the forward fails, the local copy is removed again (rollback) and
``ReplicationError`` is reported.

The store verifies the checksum on every read, so a corrupted chunk becomes an
explicit ``ChecksumMismatchError`` that D15 can turn into a repair.
"""
from __future__ import annotations

import argparse
import base64
import binascii
import logging
import os
import threading
import time

from src.common.config import (
    DEFAULT_HOST,
    HEARTBEAT_INTERVAL,
    LOG_DIR,
    MDS_PORT,
    RPC_TIMEOUT,
    dn_data_dir,
)
from src.common.logutil import setup_logging
from src.dn.replication import (
    ReplicationError,
    forward_put,
    normalize_pipeline,
)
from src.dn.storage import DNStore, InvalidChunkDataError
from src.rpc.client import RPCClient
from src.rpc.fault import FaultConfig
from src.rpc.server import RPCServer


def _decode_chunk_payload(data) -> bytes:
    if not isinstance(data, str):
        raise InvalidChunkDataError("chunk data must be a base64 string")
    try:
        return base64.b64decode(data, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise InvalidChunkDataError(f"invalid base64 chunk data: {exc}") from exc


def build_server(
    dn_id: str,
    host: str,
    port: int,
    *,
    store: DNStore | None = None,
    data_dir: str | None = None,
    fault: FaultConfig | None = None,
    mds_host: str | None = None,
    mds_port: int | None = None,
    heartbeat_interval: float | None = None,
) -> RPCServer:
    if store is None:
        store = DNStore(data_dir or dn_data_dir(dn_id))
    server = RPCServer(f"dn-{dn_id}", host, port, fault=fault or FaultConfig.from_env())
    server.store = store  # exposed for tests and the shutdown path

    @server.method
    def ping():
        inventory = store.inventory()
        return {
            "role": "dn",
            "dn_id": dn_id,
            "pid": os.getpid(),
            "time": time.time(),
            "chunks": inventory["count"],
            "total_bytes": inventory["total_bytes"],
        }

    @server.method
    def echo(text=""):
        return {"text": text, "dn_id": dn_id, "pid": os.getpid()}

    @server.method
    def put_chunk(chunk_id, data, checksum=None, pipeline=None):
        hops = normalize_pipeline(pipeline, self_dn_id=dn_id)
        payload = _decode_chunk_payload(data)
        meta = store.put_chunk(chunk_id, payload, expect_checksum=checksum)
        replicas = [dn_id]

        if hops:
            try:
                downstream = forward_put(
                    dn_id,
                    chunk_id,
                    data,
                    checksum,
                    hops,
                    timeout=RPC_TIMEOUT,
                )
            except Exception as exc:  # noqa: BLE001 - roll back any replication failure
                try:
                    store.delete_chunk(chunk_id)
                except Exception:  # noqa: BLE001 - rollback is best effort
                    server.logger.exception(
                        "failed to roll back local chunk %s on %s", chunk_id, dn_id
                    )
                server.logger.warning(
                    "replication failed, rolled back local chunk %s on %s: %s",
                    chunk_id, dn_id, exc,
                )
                if isinstance(exc, ReplicationError):
                    raise
                raise ReplicationError(
                    f"replication from {dn_id} failed for chunk {chunk_id}: {exc}"
                ) from exc
            replicas.extend(downstream["replicas"])
            server.logger.info(
                "replicated chunk=%s size=%s checksum=%s replicas=%s fsynced=%s",
                chunk_id, meta["size"], meta["checksum"], replicas,
                bool(getattr(store, "fsync", True)),
            )

        reply = dict(meta)
        reply.update(
            {
                "dn_id": dn_id,
                "replicas": replicas,
                "fsynced": bool(getattr(store, "fsync", True)),
            }
        )
        return reply

    @server.method
    def get_chunk(chunk_id):
        payload, meta = store.get_chunk(chunk_id)
        return {
            "chunk_id": meta["chunk_id"],
            "size": meta["size"],
            "checksum": meta["checksum"],
            "data": base64.b64encode(payload).decode("ascii"),
        }

    @server.method
    def delete_chunk(chunk_id):
        return store.delete_chunk(chunk_id)

    @server.method
    def verify_chunk(chunk_id):
        return store.verify_chunk(chunk_id)

    @server.method
    def stat_chunk(chunk_id):
        return store.stat_chunk(chunk_id)

    @server.method
    def list_chunks():
        return store.list_chunks()

    @server.method
    def inventory():
        return store.inventory()

    @server.method
    def replicate_chunk(chunk_id, target):
        hops = normalize_pipeline([target], self_dn_id=dn_id)
        hop = hops[0]
        payload, meta = store.get_chunk(chunk_id)
        encoded = base64.b64encode(payload).decode("ascii")
        client = RPCClient(
            f"{dn_id}.replicate->{hop['dn_id']}",
            hop["host"],
            hop["port"],
            timeout=RPC_TIMEOUT,
        )
        try:
            reply = client.call(
                "put_chunk",
                chunk_id=chunk_id,
                data=encoded,
                checksum=meta["checksum"],
                pipeline=[],
            )
        except Exception as exc:  # noqa: BLE001 - wrap as repair failure
            raise ReplicationError(
                f"repair replication {dn_id}->{hop['dn_id']} failed for "
                f"{chunk_id}: {exc}"
            ) from exc
        finally:
            client.close()
        ack = reply.get("replicas") if isinstance(reply, dict) else None
        if not isinstance(ack, list) or ack != [hop["dn_id"]]:
            raise ReplicationError(
                f"repair replication {dn_id}->{hop['dn_id']} returned invalid "
                f"ack for {chunk_id}: {reply!r}"
            )
        server.logger.info(
            "replicate_chunk %s copied %s -> %s (%s bytes)",
            chunk_id, dn_id, hop["dn_id"], meta["size"],
        )
        return {
            "chunk_id": chunk_id,
            "size": meta["size"],
            "checksum": meta["checksum"],
            "replicas": [dn_id, hop["dn_id"]],
        }

    if mds_port is not None:
        hb_interval = max(
            float(HEARTBEAT_INTERVAL if heartbeat_interval is None else heartbeat_interval),
            0.01,
        )
        hb_host = mds_host or DEFAULT_HOST
        hb_port = int(mds_port)
        hb_stop = threading.Event()

        def _heartbeat_loop() -> None:
            reported_once = False
            client: RPCClient | None = None
            timeout = max(0.2, min(hb_interval * 2.0, 2.0))
            while not hb_stop.is_set():
                try:
                    inventory = store.inventory()
                    if client is None:
                        client = RPCClient(
                            f"{dn_id}.mds-heartbeat",
                            hb_host,
                            hb_port,
                            timeout=timeout,
                        )
                    reply = client.call(
                        "heartbeat_dn",
                        dn_id=dn_id,
                        host=host,
                        port=server.port,
                        chunks=inventory["count"],
                        total_bytes=inventory["total_bytes"],
                    )
                    if reply.get("needs_report") or not reported_once:
                        chunks = []
                        for item in store.list_chunks()["chunks"]:
                            verified = store.verify_chunk(item["chunk_id"])
                            if not verified.get("present"):
                                continue
                            chunks.append(
                                {
                                    "chunk_id": item["chunk_id"],
                                    "size": verified.get("size", item.get("size")),
                                    "checksum": verified.get("actual"),
                                }
                            )
                        report = client.call(
                            "report_chunks", dn_id=dn_id, chunks=chunks
                        )
                        reported_once = True
                        repairs = report.get("repairs") or {}
                        server.logger.info(
                            "reported %s chunk(s) to MDS: repaired=%s pending=%s",
                            len(chunks),
                            len(repairs.get("repaired") or []),
                            repairs.get("pending_count"),
                        )
                except Exception as exc:  # noqa: BLE001 - heartbeat retries forever
                    server.logger.warning(
                        "heartbeat to MDS %s:%s failed: %s",
                        hb_host, hb_port, exc,
                    )
                    if client is not None:
                        try:
                            client.close()
                        except Exception:  # noqa: BLE001 - best effort
                            pass
                        client = None
                    reported_once = False
                hb_stop.wait(hb_interval)
            if client is not None:
                client.close()

        hb_thread = threading.Thread(
            target=_heartbeat_loop,
            name=f"dn-{dn_id}-heartbeat",
            daemon=True,
        )
        hb_thread.start()

        def _stop_heartbeat() -> None:
            hb_stop.set()
            if hb_thread is not threading.current_thread():
                hb_thread.join(timeout=1.5)

        server.add_shutdown_hook(_stop_heartbeat)

    return server


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="DFS data node")
    parser.add_argument("--dn-id", default="dn1", choices=["dn1", "dn2"])
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="defaults to the port configured for --dn-id",
    )
    parser.add_argument("--data-dir", default=None, help="defaults to data/dn/<dn-id>")
    parser.add_argument("--log-dir", default=LOG_DIR)
    parser.add_argument("--mds-host", default=DEFAULT_HOST)
    parser.add_argument("--mds-port", type=int, default=MDS_PORT)
    parser.add_argument("--heartbeat-interval", type=float, default=HEARTBEAT_INTERVAL)
    args = parser.parse_args(argv)

    from src.common.config import DN_PORTS

    port = args.port if args.port is not None else DN_PORTS[args.dn_id]
    data_dir = args.data_dir or dn_data_dir(args.dn_id)
    logger = setup_logging(f"dn-{args.dn_id}", log_dir=args.log_dir)
    server = build_server(
        args.dn_id,
        args.host,
        port,
        data_dir=data_dir,
        mds_host=args.mds_host,
        mds_port=args.mds_port,
        heartbeat_interval=args.heartbeat_interval,
    )
    logger.info(
        "%s starting on %s:%s (pid=%s) data_dir=%s",
        args.dn_id, args.host, port, os.getpid(), data_dir,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("%s interrupted, shutting down", args.dn_id)
    finally:
        server.stop()
        server.store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
