"""Data node entry point.

D4 scope: chunk storage with SHA-256 checksums, exposed over RPC.

Chunk bodies travel as base64 strings because the RPC layer speaks JSON:

    put_chunk(chunk_id, data, checksum=None)  -> chunk metadata
    get_chunk(chunk_id)                       -> metadata + base64 data
    delete_chunk(chunk_id) / list_chunks() / stat_chunk(chunk_id) / inventory()

The store verifies the checksum on every read, so a corrupted chunk becomes an
explicit ``ChecksumMismatchError`` that D15 can turn into a repair.
"""
from __future__ import annotations

import argparse
import base64
import binascii
import logging
import os
import time

from src.common.config import DEFAULT_HOST, LOG_DIR, dn_data_dir
from src.common.logutil import setup_logging
from src.dn.storage import DNStore, InvalidChunkDataError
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
    def put_chunk(chunk_id, data, checksum=None):
        payload = _decode_chunk_payload(data)
        return store.put_chunk(chunk_id, payload, expect_checksum=checksum)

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
    def stat_chunk(chunk_id):
        return store.stat_chunk(chunk_id)

    @server.method
    def list_chunks():
        return store.list_chunks()

    @server.method
    def inventory():
        return store.inventory()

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
    args = parser.parse_args(argv)

    from src.common.config import DN_PORTS

    port = args.port if args.port is not None else DN_PORTS[args.dn_id]
    data_dir = args.data_dir or dn_data_dir(args.dn_id)
    logger = setup_logging(f"dn-{args.dn_id}", log_dir=args.log_dir)
    server = build_server(args.dn_id, args.host, port, data_dir=data_dir)
    logger.info(
        "%s starting on %s:%s (pid=%s) data_dir=%s",
        args.dn_id, args.host, port, os.getpid(), data_dir,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("%s interrupted, shutting down", args.dn_id)
    finally:
        server.store.close()
        server.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
