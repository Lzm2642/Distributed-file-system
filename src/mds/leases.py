"""Per-file read/write leases managed by the metadata server.

A lease is a time-bounded grant stored in memory:

* ``r`` leases are shared: many clients may hold one read lease on a file.
* ``w`` leases are exclusive: a writer conflicts with every active read or
  write lease on the same inode.
* Every lease has a monotonic deadline (``time.monotonic``) and is renewed
  explicitly via ``renew_lease``. Expired leases are removed lazily before
  every operation and periodically by a background sweeper thread.
* Conflicts raise ``LeaseBusyError`` with ``wire_code = "LEASE_BUSY"`` and a
  structured ``details`` payload containing ``retry_after`` (seconds until the
  conflicting lease expires).
"""
from __future__ import annotations

import logging
import threading
import time
import uuid
from dataclasses import dataclass

from src.common.config import LEASE_SWEEP_INTERVAL, LEASE_TTL_SECONDS


class LeaseError(Exception):
    """Base class for lease errors surfaced over RPC."""


class InvalidLeaseModeError(LeaseError):
    pass


class LeaseBusyError(LeaseError):
    wire_code = "LEASE_BUSY"

    def __init__(
        self,
        message: str,
        *,
        retry_after: float,
        inode_id: int,
        mode: str,
        holders: list[dict],
    ) -> None:
        super().__init__(message)
        self.details = {
            "retry_after": round(max(float(retry_after), 0.001), 3),
            "inode_id": int(inode_id),
            "mode": mode,
            "holders": holders,
        }


class LeaseNotFoundError(LeaseError):
    pass


class LeaseOwnershipError(LeaseError):
    pass


class LeaseModeError(LeaseError):
    pass


def normalize_mode(mode: str) -> str:
    if isinstance(mode, str):
        lowered = mode.strip().lower()
        if lowered in ("r", "read", "ro"):
            return "r"
        if lowered in ("w", "write"):
            return "w"
    raise InvalidLeaseModeError(f"unsupported lease mode: {mode!r}")


@dataclass
class Lease:
    lease_id: str
    inode_id: int
    owner: str
    mode: str
    ttl: float
    acquired_mono: float
    expires_mono: float
    acquired_wall: float

    def to_dict(self, now_mono: float) -> dict:
        remaining = max(0.0, self.expires_mono - now_mono)
        return {
            "lease_id": self.lease_id,
            "inode_id": self.inode_id,
            "owner": self.owner,
            "mode": self.mode,
            "ttl": self.ttl,
            "acquired_at": self.acquired_wall,
            "expires_at": time.time() + remaining,
            "expires_in": remaining,
        }


class LeaseManager:
    def __init__(
        self,
        default_ttl: float = LEASE_TTL_SECONDS,
        *,
        logger: logging.Logger | None = None,
    ) -> None:
        self.default_ttl = max(float(default_ttl), 0.01)
        self.logger = logger or logging.getLogger("mds.leases")
        self._lock = threading.RLock()
        self._leases: dict[str, Lease] = {}
        self._sweeper: threading.Thread | None = None
        self._stop_event = threading.Event()

    # ------------------------------------------------------------ lifecycle
    def start_sweeper(self, interval: float = LEASE_SWEEP_INTERVAL) -> None:
        with self._lock:
            if self._sweeper is not None and self._sweeper.is_alive():
                return
            self._stop_event = threading.Event()
            self._sweeper = threading.Thread(
                target=self._sweep_loop,
                args=(max(float(interval), 0.01),),
                name="mds-lease-sweeper",
                daemon=True,
            )
            self._sweeper.start()

    def stop_sweeper(self) -> None:
        with self._lock:
            thread, self._sweeper = self._sweeper, None
            self._stop_event.set()
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=1.5)

    def _sweep_loop(self, interval: float) -> None:
        while not self._stop_event.wait(interval):
            try:
                self.sweep_expired()
            except Exception:  # noqa: BLE001 - sweeper must keep running
                self.logger.exception("lease sweeper failed")

    # -------------------------------------------------------------- internals
    def _sweep_locked(self, now_mono: float) -> list[Lease]:
        expired = [
            lease for lease in self._leases.values() if lease.expires_mono <= now_mono
        ]
        for lease in expired:
            del self._leases[lease.lease_id]
        return expired

    def _ttl(self, ttl: float | None) -> float:
        if ttl is None:
            return self.default_ttl
        try:
            value = float(ttl)
        except (TypeError, ValueError):
            return self.default_ttl
        return value if value > 0 else self.default_ttl

    def _sweep_logged(self, expired: list[Lease]) -> None:
        if expired:
            self.logger.info(
                "swept %d expired lease(s): %s",
                len(expired),
                ", ".join(
                    f"{lease.lease_id}(inode={lease.inode_id},mode={lease.mode})"
                    for lease in expired
                ),
            )

    # ------------------------------------------------------------- public API
    def acquire(
        self,
        inode_id: int,
        mode: str,
        owner: str,
        *,
        ttl: float | None = None,
    ) -> dict:
        mode = normalize_mode(mode)
        owner = str(owner or "anonymous")
        inode_id = int(inode_id)
        lease_ttl = self._ttl(ttl)
        with self._lock:
            now = time.monotonic()
            self._sweep_logged(self._sweep_locked(now))
            active = [
                lease
                for lease in self._leases.values()
                if lease.inode_id == inode_id
            ]
            if mode == "r":
                conflicts = [lease for lease in active if lease.mode == "w"]
            else:
                conflicts = active
            if conflicts:
                retry_after = max(
                    lease.expires_mono - now for lease in conflicts
                )
                holders = [
                    {
                        "lease_id": lease.lease_id,
                        "owner": lease.owner,
                        "mode": lease.mode,
                        "expires_in": round(
                            max(0.0, lease.expires_mono - now), 3
                        ),
                    }
                    for lease in conflicts
                ]
                raise LeaseBusyError(
                    f"file inode {inode_id} is busy ({mode} lease conflicts "
                    f"with {len(conflicts)} active lease(s)); "
                    f"retry after {max(retry_after, 0.001):.3f}s",
                    retry_after=retry_after,
                    inode_id=inode_id,
                    mode=mode,
                    holders=holders,
                )
            lease = Lease(
                lease_id=f"L{uuid.uuid4().hex[:12]}",
                inode_id=inode_id,
                owner=owner,
                mode=mode,
                ttl=lease_ttl,
                acquired_mono=now,
                expires_mono=now + lease_ttl,
                acquired_wall=time.time(),
            )
            self._leases[lease.lease_id] = lease
            self.logger.info(
                "lease acquired id=%s inode=%s mode=%s owner=%s ttl=%.3fs",
                lease.lease_id, inode_id, mode, owner, lease_ttl,
            )
            return lease.to_dict(now)

    def renew(
        self,
        lease_id: str,
        *,
        owner: str | None = None,
        ttl: float | None = None,
    ) -> dict:
        with self._lock:
            now = time.monotonic()
            self._sweep_logged(self._sweep_locked(now))
            lease = self._leases.get(str(lease_id))
            if lease is None:
                raise LeaseNotFoundError(
                    f"lease expired or unknown: {lease_id}"
                )
            if owner is not None and lease.owner != str(owner):
                raise LeaseOwnershipError(
                    f"lease {lease_id} is owned by {lease.owner!r}, not {owner!r}"
                )
            lease.ttl = self._ttl(ttl if ttl is not None else lease.ttl)
            lease.expires_mono = now + lease.ttl
            self.logger.info(
                "lease renewed id=%s inode=%s owner=%s ttl=%.3fs",
                lease.lease_id, lease.inode_id, lease.owner, lease.ttl,
            )
            return lease.to_dict(now)

    def release(self, lease_id: str, *, owner: str | None = None) -> dict:
        with self._lock:
            now = time.monotonic()
            self._sweep_logged(self._sweep_locked(now))
            lease = self._leases.get(str(lease_id))
            if lease is None:
                return {"released": False, "lease_id": str(lease_id)}
            if owner is not None and lease.owner != str(owner):
                raise LeaseOwnershipError(
                    f"lease {lease_id} is owned by {lease.owner!r}, not {owner!r}"
                )
            del self._leases[lease.lease_id]
            self.logger.info(
                "lease released id=%s inode=%s mode=%s owner=%s",
                lease.lease_id, lease.inode_id, lease.mode, lease.owner,
            )
            return {
                "released": True,
                "lease_id": lease.lease_id,
                "inode_id": lease.inode_id,
                "mode": lease.mode,
            }

    def require_write(
        self,
        lease_id: str | None,
        *,
        inode_id: int,
        owner: str | None = None,
    ) -> Lease:
        with self._lock:
            now = time.monotonic()
            self._sweep_logged(self._sweep_locked(now))
            if not lease_id:
                raise LeaseNotFoundError("commit_write requires a write lease_id")
            lease = self._leases.get(str(lease_id))
            if lease is None:
                raise LeaseNotFoundError(
                    f"write lease expired or unknown: {lease_id}"
                )
            if owner is not None and lease.owner != str(owner):
                raise LeaseOwnershipError(
                    f"lease {lease_id} is owned by {lease.owner!r}, not {owner!r}"
                )
            if lease.mode != "w":
                raise LeaseModeError(
                    f"lease {lease_id} is a read lease; a write lease is required"
                )
            if lease.inode_id != int(inode_id):
                raise LeaseOwnershipError(
                    f"lease {lease_id} belongs to inode {lease.inode_id}, "
                    f"not {inode_id}"
                )
            return lease

    def sweep_expired(self, now_mono: float | None = None) -> dict:
        with self._lock:
            now = time.monotonic() if now_mono is None else float(now_mono)
            expired = self._sweep_locked(now)
            self._sweep_logged(expired)
            return {
                "expired": len(expired),
                "expired_ids": [lease.lease_id for lease in expired],
                "active": len(self._leases),
            }

    def list_leases(self, inode_id: int | None = None) -> dict:
        with self._lock:
            now = time.monotonic()
            self._sweep_logged(self._sweep_locked(now))
            leases = [
                lease.to_dict(now)
                for lease in sorted(self._leases.values(), key=lambda item: item.lease_id)
                if inode_id is None or lease.inode_id == int(inode_id)
            ]
            return {"count": len(leases), "leases": leases}
