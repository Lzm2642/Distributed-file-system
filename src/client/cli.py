"""Client CLI.

File commands (D5/D6):
    mkdir PATH                 create a directory
    touch PATH                 create an empty file (idempotent)
    write PATH [--text T | --file LOCAL | < stdin]
    read PATH [--out LOCAL]    print to stdout or save to a local file
    rm PATH                    delete a file or an empty directory
    stat PATH                  show inode attributes as JSON
    ls [PATH]                  list a directory

Service commands (D1):
    serve                      run the client-side RPC service
    ping [TARGET]              health-check MDS / DNs / clients

Every file command appends a structured line to ``logs/ops-<name>.log`` and
prints ``OK ...`` on success or exits with status 1 on failure.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

from src.client.cache import ClientCache
from src.client.fs import ClientError, DFSClient
from src.common.config import (
    CACHE_DIR,
    CLIENT_PORTS,
    DEFAULT_HOST,
    DN_PORTS,
    LOG_DIR,
    MDS_PORT,
    PARALLEL_WORKERS,
)
from src.common.errors import RPCError
from src.common.logutil import setup_logging
from src.rpc.client import RPCClient
from src.rpc.fault import FaultConfig
from src.rpc.server import RPCServer


# --------------------------------------------------------------- service ops
def build_server(
    name: str,
    host: str,
    port: int,
    *,
    fault: FaultConfig | None = None,
    cache_dir: str | None = None,
) -> RPCServer:
    server = RPCServer(name, host, port, fault=fault or FaultConfig.from_env())
    cache = ClientCache(cache_dir or os.path.join(CACHE_DIR, name))

    @server.method
    def ping():
        return {
            "role": "client",
            "name": name,
            "pid": os.getpid(),
            "time": time.time(),
        }

    @server.method
    def invalidate(file_id=None, path=None, version=None):
        evicted = cache.invalidate(inode_id=file_id, path=path)
        server.logger.info(
            "cache invalidate request file_id=%s path=%s version=%s evicted=%s",
            file_id, path, version, evicted,
        )
        return {
            "accepted": True,
            "file_id": file_id,
            "path": path,
            "version": version,
            "evicted": evicted,
        }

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
    cache_dir = args.cache_dir or os.path.join(CACHE_DIR, args.name)
    server = build_server(args.name, args.host, port, cache_dir=cache_dir)
    service_id = f"service-{args.name}"
    registered = False
    try:
        registrar = RPCClient(
            f"{args.name}.register", args.mds_host, args.mds_port, timeout=1.0
        )
        try:
            registrar.call(
                "register_client",
                client_id=service_id,
                host=args.host,
                port=port,
            )
            registered = True
            logger.info(
                "client service %s registered with MDS for invalidation", service_id
            )
        except Exception as exc:  # noqa: BLE001 - MDS may still be starting
            logger.warning(
                "failed to register client service with MDS at %s:%s: %s",
                args.mds_host, args.mds_port, exc,
            )
        finally:
            registrar.close()
        logger.info("client %s service starting on %s:%s", args.name, args.host, port)
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("client %s interrupted, shutting down", args.name)
    finally:
        if registered:
            try:
                registrar = RPCClient(
                    f"{args.name}.unregister",
                    args.mds_host,
                    args.mds_port,
                    timeout=0.5,
                )
                try:
                    registrar.call("unregister_client", client_id=service_id)
                finally:
                    registrar.close()
            except Exception:  # noqa: BLE001 - best effort on shutdown
                pass
        server.stop()
    return 0


# ---------------------------------------------------------------- file ops
def _open_client(args: argparse.Namespace) -> DFSClient:
    # File commands print their result to stdout; structured op logs go to
    # logs/ops-<name>.log, so the console logging handler stays off to keep
    # machine-readable output clean.
    setup_logging(args.name, log_dir=args.log_dir, console=False)
    return DFSClient(
        host=args.host,
        mds_port=args.mds_port,
        dn_ports={"dn1": args.dn1_port, "dn2": args.dn2_port},
        client_name=args.name,
        log_dir=args.log_dir,
        cache_dir=args.cache_dir,
        cache_ttl=args.cache_ttl,
        cache_capacity=args.cache_capacity,
        parallel_workers=args.parallel_workers,
        user=args.user,
        groups=args.groups,
    )


def _parse_mode(value) -> int:
    if isinstance(value, int):
        return value
    text = str(value).strip().lower()
    try:
        if text.startswith(("0o", "0x")):
            return int(text, 0)
        return int(text, 8)
    except ValueError as exc:
        raise ValueError(f"invalid permission mode: {value!r}") from exc


def cmd_mkdir(args: argparse.Namespace) -> int:
    mode = _parse_mode(getattr(args, "mode", "0o755"))
    with _open_client(args) as client:
        result = client.mkdir(args.path, mode)
    print(
        f"OK mkdir {args.path} (inode={result['id']}, mode={oct(result['mode'])}, "
        f"owner={result.get('owner')}, group={result.get('group')})"
    )
    return 0


def cmd_touch(args: argparse.Namespace) -> int:
    mode = _parse_mode(getattr(args, "mode", "0o644"))
    with _open_client(args) as client:
        result = client.touch(args.path, mode)
    print(
        f"OK touch {args.path} (inode={result['id']}, version={result['version']}, "
        f"mode={oct(result['mode'])}, owner={result.get('owner')})"
    )
    return 0


def cmd_chmod(args: argparse.Namespace) -> int:
    mode = _parse_mode(args.mode)
    with _open_client(args) as client:
        result = client.chmod(args.path, mode)
    print(f"OK chmod {args.path} (mode={oct(result['mode'])})")
    return 0


def cmd_write(args: argparse.Namespace) -> int:
    if args.text is not None:
        data = args.text.encode("utf-8")
    elif args.file is not None:
        with open(args.file, "rb") as fh:
            data = fh.read()
    else:
        data = sys.stdin.buffer.read()
    with _open_client(args) as client:
        result = client.write(args.path, data)
    print(
        f"OK write {args.path} (bytes={result['size']}, version={result['version']}, "
        f"chunks={len(result['chunks'])})"
    )
    return 0


def cmd_read(args: argparse.Namespace) -> int:
    with _open_client(args) as client:
        data = client.read(args.path)
    if args.out:
        with open(args.out, "wb") as fh:
            fh.write(data)
        print(f"OK read {args.path} ({len(data)} bytes) -> {args.out}")
    else:
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.flush()
    return 0


def cmd_rm(args: argparse.Namespace) -> int:
    with _open_client(args) as client:
        result = client.rm(args.path)
    print(f"OK rm {args.path} (kind={result['kind']})")
    return 0


def cmd_stat(args: argparse.Namespace) -> int:
    with _open_client(args) as client:
        result = client.stat(args.path)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def cmd_ls(args: argparse.Namespace) -> int:
    with _open_client(args) as client:
        result = client.ls(args.path)
    print(f"listing {result['path']}")
    print(f"{'KIND':<5} {'SIZE':>10} {'VER':>4}  NAME")
    for entry in result["entries"]:
        kind = "d" if entry["kind"] == "dir" else "-"
        print(f"{kind:<5} {entry['size']:>10} {entry['version']:>4}  {entry['name']}")
    if not result["entries"]:
        print("(empty)")
    return 0


# ------------------------------------------------------------------- parser
def _add_client_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--mds-port", type=int, default=MDS_PORT)
    parser.add_argument("--dn1-port", type=int, default=DN_PORTS["dn1"])
    parser.add_argument("--dn2-port", type=int, default=DN_PORTS["dn2"])
    parser.add_argument("--name", default="client-cli")
    parser.add_argument("--log-dir", default=LOG_DIR)
    parser.add_argument("--cache-dir", default=None)
    parser.add_argument("--cache-ttl", type=float, default=None)
    parser.add_argument("--cache-capacity", type=int, default=None)
    parser.add_argument("--parallel-workers", type=int, default=PARALLEL_WORKERS)
    parser.add_argument("--user", default="root")
    parser.add_argument("--groups", default=None, help="comma-separated group names")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="DFS client")
    sub = parser.add_subparsers(dest="command", required=True)

    serve = sub.add_parser("serve", help="run the client-side RPC service")
    serve.add_argument("--name", default="client1")
    serve.add_argument("--host", default=DEFAULT_HOST)
    serve.add_argument("--port", type=int, default=None)
    serve.add_argument("--log-dir", default=LOG_DIR)
    serve.add_argument("--cache-dir", default=None)
    serve.add_argument("--mds-host", default=DEFAULT_HOST)
    serve.add_argument("--mds-port", type=int, default=MDS_PORT)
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

    mkdir = sub.add_parser("mkdir", help="create a directory")
    mkdir.add_argument("path")
    mkdir.add_argument("--mode", default="0o755", help="permission bits, e.g. 700 or 0o755")
    _add_client_args(mkdir)
    mkdir.set_defaults(func=cmd_mkdir)

    touch = sub.add_parser("touch", help="create an empty file")
    touch.add_argument("path")
    touch.add_argument("--mode", default="0o644", help="permission bits, e.g. 600 or 0o644")
    _add_client_args(touch)
    touch.set_defaults(func=cmd_touch)

    chmod = sub.add_parser("chmod", help="change permission bits (owner/root only)")
    chmod.add_argument("path")
    chmod.add_argument("mode", help="octal permission bits, e.g. 600")
    _add_client_args(chmod)
    chmod.set_defaults(func=cmd_chmod)

    write = sub.add_parser("write", help="write a file (whole-file replace)")
    write.add_argument("path")
    source = write.add_mutually_exclusive_group()
    source.add_argument("--text", default=None, help="write this UTF-8 text")
    source.add_argument("--file", default=None, help="upload this local file")
    _add_client_args(write)
    write.set_defaults(func=cmd_write)

    read = sub.add_parser("read", help="read a file")
    read.add_argument("path")
    read.add_argument("--out", default=None, help="save to this local file")
    _add_client_args(read)
    read.set_defaults(func=cmd_read)

    rm = sub.add_parser("rm", help="delete a file or an empty directory")
    rm.add_argument("path")
    _add_client_args(rm)
    rm.set_defaults(func=cmd_rm)

    stat = sub.add_parser("stat", help="show file attributes")
    stat.add_argument("path")
    _add_client_args(stat)
    stat.set_defaults(func=cmd_stat)

    ls = sub.add_parser("ls", help="list a directory")
    ls.add_argument("path", nargs="?", default="/")
    _add_client_args(ls)
    ls.set_defaults(func=cmd_ls)

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return args.func(args)
    except (RPCError, ClientError, OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
