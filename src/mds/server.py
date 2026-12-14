"""Metadata server entry point.

D2-D3 scope: expose the namespace over RPC (mkdir/create/delete/stat/list)
backed by a WAL + snapshot store, so that metadata survives a restart.

The store is created from ``--data-dir`` (default ``data/mds``). Call
``checkpoint`` explicitly in tests; the server also checkpoints on shutdown
and every ``checkpoint_every`` mutations.
"""
from __future__ import annotations

import argparse
import logging
import os
import time

from src.common.config import DEFAULT_HOST, LOG_DIR, MDS_DATA_DIR, MDS_PORT
from src.common.logutil import setup_logging
from src.mds.metadata import MetadataStore
from src.rpc.fault import FaultConfig
from src.rpc.server import RPCServer


def build_server(
    host: str,
    port: int,
    *,
    store: MetadataStore | None = None,
    data_dir: str | None = None,
    fault: FaultConfig | None = None,
) -> RPCServer:
    if store is None:
        store = MetadataStore(data_dir or MDS_DATA_DIR)
    server = RPCServer("mds", host, port, fault=fault or FaultConfig.from_env())
    server.store = store  # exposed for tests and the shutdown path

    @server.method
    def ping():
        return {
            "role": "mds",
            "pid": os.getpid(),
            "time": time.time(),
            "seq": store.seq,
            "inodes": store.inode_count,
        }

    @server.method
    def echo(text=""):
        return {"text": text, "pid": os.getpid()}

    @server.method
    def stat(path):
        return store.stat(path)

    @server.method
    def mkdir(path, mode=0o755):
        return store.mkdir(path, mode)

    @server.method
    def create(path, mode=0o644):
        return store.create(path, mode)

    @server.method
    def delete(path):
        return store.delete(path)

    @server.method(name="list")
    def list_dir(path="/"):
        return store.list_dir(path)

    @server.method
    def update(inode_id, fields):
        return store.update(inode_id, fields)

    @server.method
    def checkpoint():
        return store.checkpoint()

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
        try:
            server.store.checkpoint()
        except Exception:  # noqa: BLE001 - shutdown must not mask the exit reason
            logger.exception("final checkpoint failed")
        server.store.close()
        server.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
