"""Real multi-process smoke test for topic (六) requirements.

Launches independent MDS, DN1, DN2 and multiple CLI client processes on free
ports with a temporary data directory, then exercises:

T1  two client processes read the same file concurrently;
T2  two client processes write the same file concurrently (lease serialization);
T3  kill DN1, wait for heartbeat timeout, a fresh client still reads via DN2;
T4  while DN1 is down the file is written in degraded mode (pending repair),
    then DN1 is restarted, reports chunks and the missing replica is rebuilt.

Run from the project root::

    python scripts/multiprocess_test.py
"""
from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from src.rpc.client import RPCClient  # noqa: E402

PYTHON = sys.executable


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class MultiProcessTest:
    def __init__(self) -> None:
        self.root = tempfile.mkdtemp(prefix="dfs-multiprocess-")
        self.log_dir = os.path.join(self.root, "logs")
        os.makedirs(self.log_dir, exist_ok=True)
        self.mds_port = free_port()
        self.dn1_port = free_port()
        self.dn2_port = free_port()
        self.dn1_dir = os.path.join(self.root, "dn1")
        self.dn2_dir = os.path.join(self.root, "dn2")
        self.mds_dir = os.path.join(self.root, "mds")
        self.procs: list[subprocess.Popen] = []
        self.mds: RPCClient | None = None
        self._cli_seq = 0

    # ------------------------------------------------------------- processes
    def _popen(self, args: list[str]) -> subprocess.Popen:
        kwargs = {}
        if os.name == "nt":
            kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        process = subprocess.Popen(
            [PYTHON, *args],
            cwd=PROJECT_ROOT,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            **kwargs,
        )
        self.procs.append(process)
        return process

    def start_mds(self) -> None:
        self._popen([
            "-m", "src.mds.server",
            "--host", "127.0.0.1",
            "--port", str(self.mds_port),
            "--data-dir", self.mds_dir,
            "--log-dir", self.log_dir,
        ])

    def start_dn(self, dn_id: str, data_dir: str, port: int) -> subprocess.Popen:
        return self._popen([
            "-m", "src.dn.server",
            "--dn-id", dn_id,
            "--host", "127.0.0.1",
            "--port", str(port),
            "--data-dir", data_dir,
            "--log-dir", self.log_dir,
            "--mds-host", "127.0.0.1",
            "--mds-port", str(self.mds_port),
        ])

    def _stop(self, process: subprocess.Popen) -> None:
        if process.poll() is not None:
            return
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=3)

    def cleanup(self) -> None:
        if self.mds is not None:
            try:
                self.mds.close()
            except Exception:
                pass
        for process in list(self.procs):
            self._stop(process)
        shutil.rmtree(self.root, ignore_errors=True)

    # --------------------------------------------------------------- helpers
    def rpc(self) -> RPCClient:
        if self.mds is None:
            self.mds = RPCClient(
                "multiprocess-driver", "127.0.0.1", self.mds_port, timeout=5.0
            )
        return self.mds

    def wait_until(self, predicate, timeout: float = 10.0, interval: float = 0.15) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                if predicate():
                    return True
            except Exception:
                pass
            time.sleep(interval)
        return False

    def cli_command(self, name: str, args: list[str]) -> list[str]:
        return [
            PYTHON, "-m", "src.client.cli", *args,
            "--host", "127.0.0.1",
            "--mds-port", str(self.mds_port),
            "--dn1-port", str(self.dn1_port),
            "--dn2-port", str(self.dn2_port),
            "--name", name,
            "--log-dir", self.log_dir,
            "--cache-dir", os.path.join(self.root, "cache", name),
        ]

    def run_cli(self, name: str, args: list[str], timeout: float = 25.0) -> subprocess.CompletedProcess:
        command = self.cli_command(name, args)
        result = subprocess.run(
            command, cwd=PROJECT_ROOT, capture_output=True, text=True,
            timeout=timeout, encoding="utf-8", errors="replace",
        )
        if result.returncode != 0:
            raise AssertionError(
                f"CLI failed ({name} {args}): rc={result.returncode}\n"
                f"stdout={result.stdout}\nstderr={result.stderr}"
            )
        return result

    def spawn_cli(self, name: str, args: list[str]) -> subprocess.Popen:
        return subprocess.Popen(
            self.cli_command(name, args), cwd=PROJECT_ROOT,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            encoding="utf-8", errors="replace",
        )

    def assert_true(self, condition: bool, message: str) -> None:
        if not condition:
            raise AssertionError(message)

    # ------------------------------------------------------------------ run
    def run(self) -> None:
        print(f"[setup] temp={self.root} mds={self.mds_port} dn1={self.dn1_port} dn2={self.dn2_port}")
        self.start_mds()
        dn1_proc = self.start_dn("dn1", self.dn1_dir, self.dn1_port)
        self.start_dn("dn2", self.dn2_dir, self.dn2_port)

        self.assert_true(
            self.wait_until(lambda: self.rpc().call("ping").get("role") == "mds", timeout=8),
            "MDS did not start",
        )
        self.assert_true(
            self.wait_until(
                lambda: set(self.rpc().call("dn_status").get("alive") or [])
                >= {"dn1", "dn2"},
                timeout=8,
            ),
            "DN heartbeats did not register with MDS",
        )

        # Prepare a file under /mp (mkdir inode 2, file inode 3 -> primary dn2).
        self.run_cli("mp-setup", ["mkdir", "/mp"])
        self.run_cli("mp-setup", ["write", "/mp/data.bin", "--text", "initial-content"])
        info = self.rpc().call("stat", path="/mp/data.bin")
        self.assert_true(len(info["chunks"]) == 1, "expected one chunk")
        self.assert_true(
            set(info["chunks"][0]["replicas"]) == {"dn1", "dn2"},
            f"expected two replicas on different DNs: {info['chunks'][0]}",
        )
        print("[ok] cluster started, dual-replica file created")

        # T1: two independent client processes read concurrently.
        out_a = os.path.join(self.root, "read_a.txt")
        out_b = os.path.join(self.root, "read_b.txt")
        proc_a = self.spawn_cli("mp-read-a", ["read", "/mp/data.bin", "--out", out_a])
        proc_b = self.spawn_cli("mp-read-b", ["read", "/mp/data.bin", "--out", out_b])
        rc_a = proc_a.wait(timeout=25)
        rc_b = proc_b.wait(timeout=25)
        self.assert_true(rc_a == 0 and rc_b == 0, "concurrent read client failed")
        with open(out_a, "r", encoding="utf-8") as fh_a, open(out_b, "r", encoding="utf-8") as fh_b:
            content_a, content_b = fh_a.read(), fh_b.read()
        self.assert_true(
            content_a == content_b == "initial-content",
            f"concurrent read content mismatch: {content_a!r} vs {content_b!r}",
        )
        print("[PASS] T1 two client processes concurrent read")

        # T2: two independent client processes write the same file concurrently.
        payload_a = "concurrent-write-A-" * 20
        payload_b = "concurrent-write-B-" * 25
        write_a = self.spawn_cli("mp-write-a", ["write", "/mp/data.bin", "--text", payload_a])
        write_b = self.spawn_cli("mp-write-b", ["write", "/mp/data.bin", "--text", payload_b])
        rc_wa = write_a.wait(timeout=30)
        rc_wb = write_b.wait(timeout=30)
        self.assert_true(rc_wa == 0 and rc_wb == 0, "concurrent write client failed")
        info2 = self.rpc().call("stat", path="/mp/data.bin")
        self.assert_true(info2["version"] == 3, f"expected version 3 (1 initial + 2 writes), got {info2['version']}")
        final = self.run_cli("mp-verify", ["read", "/mp/data.bin"]).stdout
        self.assert_true(
            final in (payload_a, payload_b),
            "final content is not one of the two complete payloads (half write?)",
        )
        self.assert_true(
            self.rpc().call("list_leases")["count"] == 0,
            "lease was not released after concurrent writes",
        )
        print(f"[PASS] T2 two client processes concurrent write (version=3, lease serialized)")

        # T3: kill DN1 process, wait for 3 missed heartbeats -> dead, read via DN2.
        self._stop(dn1_proc)
        self.assert_true(
            self.wait_until(
                lambda: "dn1" in (self.rpc().call("dn_status").get("dead") or []),
                timeout=10,
            ),
            f"DN1 was not marked dead after heartbeat timeout: {self.rpc().call('dn_status')}",
        )
        failover = self.run_cli("mp-failover", ["read", "/mp/data.bin"])
        self.assert_true(failover.stdout == final, "read after DN1 kill returned stale/wrong content")
        print("[PASS] T3 DN1 killed, heartbeat timeout marked dead, read succeeded via DN2")

        # T4: while DN1 is down, write triggers degraded single-replica pending repair;
        # restart DN1 -> report_chunks -> repair from DN2 -> healthy two replicas.
        repair_payload = "degraded-then-repaired-payload"
        self.run_cli("mp-degrade", ["write", "/mp/data.bin", "--text", repair_payload])
        pending = self.rpc().call("pending_repairs")
        self.assert_true(pending["count"] == 1, f"expected 1 pending repair, got {pending}")
        degraded_chunk = self.rpc().call("stat", path="/mp/data.bin")["chunks"][0]
        self.assert_true(degraded_chunk["replicas"] == ["dn2"], f"unexpected replicas: {degraded_chunk}")
        self.assert_true(degraded_chunk.get("pending_replicas") == ["dn1"], "pending_replicas not recorded")

        dn1_proc = self.start_dn("dn1", self.dn1_dir, self.dn1_port)
        self.assert_true(
            self.wait_until(
                lambda: "dn1" in (self.rpc().call("dn_status").get("alive") or [])
                and self.rpc().call("pending_repairs")["count"] == 0,
                timeout=10,
            ),
            f"repair did not complete after DN1 restart: pending={self.rpc().call('pending_repairs')}",
        )
        repaired_entry = self.rpc().call(
            "get_replicas", chunk_id=degraded_chunk["chunk_id"]
        )
        self.assert_true(
            repaired_entry["state"] == "healthy"
            and set(repaired_entry["replicas"]) == {"dn1", "dn2"},
            f"replica not restored: {repaired_entry}",
        )
        repaired_path = os.path.join(
            self.dn1_dir, "chunks", degraded_chunk["chunk_id"] + ".dat"
        )
        self.assert_true(os.path.exists(repaired_path), "repaired chunk file missing on DN1")
        repaired_read = self.run_cli("mp-repaired", ["read", "/mp/data.bin"])
        self.assert_true(
            repaired_read.stdout == repair_payload,
            "content after repair differs from written payload",
        )
        history = self.rpc().call("repair_history", limit=20)["events"]
        actions = {event["action"] for event in history}
        self.assert_true("repaired" in actions, f"no repaired event in history: {history}")
        print("[PASS] T4 degraded write -> DN1 restart report -> replica rebuilt from DN2")

        print("[SUCCESS] multiprocess test T1-T4 passed")


def main() -> int:
    if PROJECT_ROOT not in sys.path:
        sys.path.insert(0, PROJECT_ROOT)
    test = MultiProcessTest()
    try:
        test.run()
        return 0
    except Exception as exc:
        print(f"[FAIL] {exc}", file=sys.stderr)
        return 1
    finally:
        test.cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
