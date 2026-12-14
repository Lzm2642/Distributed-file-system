"""Client CLI.

Sub-commands:
    serve   run the client-side RPC service (accepts cache invalidations)
    ping    health-check the MDS and/or the data nodes

The file operations (write/read/ls/...) are added in D5 once the metadata and
chunk layers exist.
"""
from __future__ import annotations

import argparse
import json
import os
import time

from src.common.config import (
    CLIENT_PORTS,
    DEFAULT_HOST,
    DN_PORTS,
    LOG_DIR,
    MDS_PORT,
)
from src.common.logutil import setup_logging
from src.rpc.client import RPCClient
from src.rpc.fault import FaultConfig
from src.rpc.server import RPCServer


def build_server(
    name: str,
    host: str,
    port: int,
    *,
    fault: FaultConfig | None = None,
) -> RPCServer:
    server = RPCServer(name, host, port, fault=fault or FaultConfig.from_env())

    @server.method
    def ping():
        return {
            "role": "client",
            "name": name,
            "pid": os.getpid(),
            "time": time.time(),
        }

    @server.method
    def invalidate(file_id=None, version=None):
        # D1 stub. D11 replaces this with a real cache invalidation hook.
        server.logger.info(
            "cache invalidate request file_id=%s version=%s", file_id, version
        )
        return {"accepted": True, "file_id": file_id, "version": version}

    return server


def _ping_one(label: str, host: str, port: int, timeout: float = 2.0) -> bool:
    try:
        with RPCClient(f"cli-{label}", host, port, timeout=timeout) as client:
            result = client.call("ping")
    except Exception as exc:  # noqa: BLE001 - health check reports every failure
        print(f"{label:8s} {host}:{port:<5d} FAIL {exc}")
        return False
    print(f"{label:8s} {host}:{port:<5d} OK   {json.dumps(result, ensure_ascii=False)}")
    return True


def cmd_ping(args: argparse.Namespace) -> int:
    targets = {
        "mds": (args.host, args.mds_port),
        "dn1": (args.host, args.dn1_port),
        "dn2": (args.host, args.dn2_port),
        "client1": (args.host, args.client1_port),
        "client2": (args.host, args.client2_port),
    }
    names = list(targets) if args.target == "all" else [args.target]
    ok = True
    for name in names:
        host, port = targets[name]
        ok = _ping_one(name, host, port, timeout=args.timeout) and ok
    return 0 if ok else 1


def cmd_serve(args: argparse.Namespace) -> int:
    port = args.port if args.port is not None else CLIENT_PORTS.get(args.name, 8011)
    logger = setup_logging(args.name, log_dir=args.log_dir)
    server = build_server(args.name, args.host, port)
    logger.info("client %s service starting on %s:%s", args.name, args.host, port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("client %s interrupted, shutting down", args.name)
    finally:
        server.stop()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="DFS client")
    sub = parser.add_subparsers(dest="command", required=True)

    serve = sub.add_parser("serve", help="run the client-side RPC service")
    serve.add_argument("--name", default="client1")
    serve.add_argument("--host", default=DEFAULT_HOST)
    serve.add_argument("--port", type=int, default=None)
    serve.add_argument("--log-dir", default=LOG_DIR)
    serve.set_defaults(func=cmd_serve)

    ping = sub.add_parser("ping", help="health-check cluster processes")
    ping.add_argument(
        "target",
        nargs="?",
        default="all",
        choices=["all", "mds", "dn1", "dn2", "client1", "client2"],
    )
    ping.add_argument("--host", default=DEFAULT_HOST)
    ping.add_argument("--mds-port", type=int, default=MDS_PORT)
    ping.add_argument("--dn1-port", type=int, default=DN_PORTS["dn1"])
    ping.add_argument("--dn2-port", type=int, default=DN_PORTS["dn2"])
    ping.add_argument("--client1-port", type=int, default=CLIENT_PORTS["client1"])
    ping.add_argument("--client2-port", type=int, default=CLIENT_PORTS["client2"])
    ping.add_argument("--timeout", type=float, default=2.0)
    ping.set_defaults(func=cmd_ping)

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
