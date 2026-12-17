"""Data-node membership tracked from periodic heartbeats.

Each DN sends ``heartbeat_dn`` every ``interval`` seconds. The monitor keeps a
monotonic ``last_seen`` timestamp and derives the missed-heartbeat count.
A node is marked ``dead`` once ``interval * miss_limit`` seconds pass without
a heartbeat (default 1s x 3 = 3s). Dead->alive transitions set
``needs_report`` so the DN re-reports its chunk inventory.
"""
from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass, field

from src.common.config import HEARTBEAT_INTERVAL, HEARTBEAT_MISS_LIMIT


class UnknownDNError(Exception):
    pass


@dataclass
class DnRecord:
    dn_id: str
    host: str
    port: int
    status: str = "alive"
    registered_at: float = 0.0
    last_heartbeat: float = 0.0
    last_seen_mono: float = 0.0
    misses: int = 0
    chunks: int = 0
    total_bytes: int = 0
    needs_report: bool = True
    reported_at: float | None = None
    reported_count: int = 0
    reported_chunks: dict[str, dict] = field(default_factory=dict)
    transitions: int = 1

    def to_dict(self, now_mono: float, interval: float, miss_limit: int) -> dict:
        return {
            "dn_id": self.dn_id,
            "host": self.host,
            "port": self.port,
            "status": self.status,
            "chunks": self.chunks,
            "total_bytes": self.total_bytes,
            "misses": self.misses,
            "miss_limit": miss_limit,
            "heartbeat_age": round(max(0.0, now_mono - self.last_seen_mono), 3),
            "last_heartbeat": self.last_heartbeat,
            "registered_at": self.registered_at,
            "needs_report": self.needs_report,
            "reported_at": self.reported_at,
            "reported_count": self.reported_count,
            "transitions": self.transitions,
            "interval": interval,
        }


class DNMonitor:
    def __init__(
        self,
        *,
        interval: float = HEARTBEAT_INTERVAL,
        miss_limit: int = HEARTBEAT_MISS_LIMIT,
        logger: logging.Logger | None = None,
    ) -> None:
        self.interval = max(float(interval), 0.01)
        self.miss_limit = max(int(miss_limit), 1)
        self.logger = logger or logging.getLogger("mds.dns")
        self._lock = threading.RLock()
        self._records: dict[str, DnRecord] = {}
        self._thread: threading.Thread | None = None
        self._stop_event = threading.Event()

    @property
    def deadline_seconds(self) -> float:
        return self.interval * self.miss_limit

    # ------------------------------------------------------------ heartbeat
    def heartbeat(
        self,
        dn_id: str,
        *,
        host: str | None = None,
        port: int | None = None,
        chunks: int | None = None,
        total_bytes: int | None = None,
    ) -> dict:
        if not isinstance(dn_id, str) or not dn_id.strip():
            raise UnknownDNError("dn_id must be a non-empty string")
        dn_id = dn_id.strip()
        now_mono = time.monotonic()
        wall = time.time()
        with self._lock:
            record = self._records.get(dn_id)
            if record is None:
                if not host or port is None:
                    raise UnknownDNError(
                        f"first heartbeat from {dn_id} requires host and port"
                    )
                try:
                    numeric_port = int(port)
                except (TypeError, ValueError) as exc:
                    raise UnknownDNError(f"invalid DN port: {port!r}") from exc
                if not 0 < numeric_port < 65536:
                    raise UnknownDNError(f"DN port out of range: {numeric_port}")
                record = DnRecord(
                    dn_id=dn_id,
                    host=str(host),
                    port=numeric_port,
                    registered_at=wall,
                    last_heartbeat=wall,
                    last_seen_mono=now_mono,
                    needs_report=True,
                )
                self._records[dn_id] = record
                self.logger.info(
                    "DN %s registered endpoint=%s:%s interval=%.3fs miss_limit=%s",
                    dn_id, record.host, record.port, self.interval, self.miss_limit,
                )
            else:
                if host:
                    record.host = str(host)
                if port is not None:
                    try:
                        numeric_port = int(port)
                    except (TypeError, ValueError) as exc:
                        raise UnknownDNError(f"invalid DN port: {port!r}") from exc
                    if not 0 < numeric_port < 65536:
                        raise UnknownDNError(f"DN port out of range: {numeric_port}")
                    record.port = numeric_port
                if record.status != "alive":
                    record.status = "alive"
                    record.transitions += 1
                    record.needs_report = True
                    self.logger.warning(
                        "DN %s rejoined after being marked %s",
                        dn_id, "dead",
                    )
                record.last_heartbeat = wall
                record.last_seen_mono = now_mono
                record.misses = 0
            if chunks is not None:
                record.chunks = int(chunks)
            if total_bytes is not None:
                record.total_bytes = int(total_bytes)
            return record.to_dict(now_mono, self.interval, self.miss_limit)

    def mark_reported(self, dn_id: str, chunks: list[dict] | None) -> dict:
        updated: dict[str, dict] = {}
        for item in chunks or []:
            if not isinstance(item, dict):
                continue
            chunk_id = item.get("chunk_id")
            if not isinstance(chunk_id, str) or not chunk_id:
                continue
            updated[chunk_id] = {
                "chunk_id": chunk_id,
                "size": item.get("size"),
                "checksum": item.get("checksum"),
            }
        with self._lock:
            record = self._records.get(str(dn_id))
            if record is None:
                raise UnknownDNError(f"unknown data node: {dn_id}")
            record.reported_chunks = updated
            record.reported_count = len(updated)
            record.reported_at = time.time()
            record.needs_report = False
            self.logger.info(
                "DN %s reported %d chunk(s)", record.dn_id, record.reported_count
            )
            return record.to_dict(
                time.monotonic(), self.interval, self.miss_limit
            )

    # --------------------------------------------------------------- expiry
    def _sweep_locked(self, now_mono: float) -> list[str]:
        newly_dead: list[str] = []
        deadline = self.interval * self.miss_limit
        for record in self._records.values():
            if record.status != "alive":
                continue
            elapsed = max(0.0, now_mono - record.last_seen_mono)
            record.misses = min(
                self.miss_limit, int(elapsed // self.interval)
            )
            if elapsed >= deadline:
                record.status = "dead"
                record.misses = self.miss_limit
                record.needs_report = True
                newly_dead.append(record.dn_id)
                self.logger.warning(
                    "DN %s marked DEAD after %d missed heartbeat(s) "
                    "(%.3fs since last heartbeat, threshold=%.3fs)",
                    record.dn_id, self.miss_limit, elapsed, deadline,
                )
        return newly_dead

    def sweep(self) -> list[str]:
        with self._lock:
            return self._sweep_locked(time.monotonic())

    def start(self) -> None:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop_event = threading.Event()
            sweep_interval = max(0.01, min(self.interval / 2.0, 0.2))
            self._thread = threading.Thread(
                target=self._loop,
                args=(sweep_interval,),
                name="mds-dn-monitor",
                daemon=True,
            )
            self._thread.start()

    def _loop(self, sweep_interval: float) -> None:
        while not self._stop_event.wait(sweep_interval):
            try:
                self.sweep()
            except Exception:  # noqa: BLE001 - monitor loop must survive
                self.logger.exception("DN monitor sweep failed")

    def stop(self) -> None:
        with self._lock:
            thread, self._thread = self._thread, None
            self._stop_event.set()
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=1.5)

    # ------------------------------------------------------------ inspection
    def snapshot(self) -> dict:
        now_mono = time.monotonic()
        with self._lock:
            self._sweep_locked(now_mono)
            dns = {
                dn_id: record.to_dict(now_mono, self.interval, self.miss_limit)
                for dn_id, record in sorted(self._records.items())
            }
            alive = sorted(
                dn_id for dn_id, record in self._records.items()
                if record.status == "alive"
            )
            dead = sorted(
                dn_id for dn_id, record in self._records.items()
                if record.status == "dead"
            )
            return {
                "interval": self.interval,
                "miss_limit": self.miss_limit,
                "deadline_seconds": self.deadline_seconds,
                "dns": dns,
                "alive": alive,
                "dead": dead,
            }

    def alive_endpoints(self) -> dict[str, dict]:
        now_mono = time.monotonic()
        with self._lock:
            self._sweep_locked(now_mono)
            return {
                dn_id: {"host": record.host, "port": record.port}
                for dn_id, record in self._records.items()
                if record.status == "alive" and record.host and record.port
            }

    def reported_map(self, dn_id: str) -> dict[str, dict]:
        with self._lock:
            record = self._records.get(str(dn_id))
            if record is None:
                return {}
            return {cid: dict(meta) for cid, meta in record.reported_chunks.items()}
