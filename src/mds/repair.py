"""Replica repair orchestration: pending repairs, scrubbing and history.

Sources of repair work:

* degraded writes record missing replicas in ``pending_replicas`` (D12);
* ``report_chunks`` marks missing or checksum-mismatched replicas degraded
  before running ``reconcile`` (D15);
* a client read that detects a corrupt replica reports it to MDS through
  ``report_bad_replica`` (D15);
* ``scrub`` verifies every healthy replica on live DNs via ``verify_chunk`` and
  rebuilds corrupt or missing ones from a surviving copy (D15).

Data copies always flow source DN -> target DN via ``replicate_chunk``; the
MDS only orchestrates metadata updates and keeps a bounded repair history for
logs and tests.
"""
from __future__ import annotations

import logging
import threading
import time

from src.common.config import REPAIR_TIMEOUT
from src.rpc.client import RPCClient


class RepairManager:
    def __init__(
        self,
        store,
        membership,
        *,
        timeout: float = REPAIR_TIMEOUT,
        logger: logging.Logger | None = None,
        history_limit: int = 500,
    ) -> None:
        self.store = store
        self.membership = membership
        self.timeout = max(float(timeout), 0.1)
        self.logger = logger or logging.getLogger("mds.repair")
        self.history_limit = max(int(history_limit), 1)
        self._lock = threading.RLock()
        self._history: list[dict] = []

    # ------------------------------------------------------------- reporting
    def _record_event(self, event: dict) -> None:
        with self._lock:
            self._history.append(event)
            if len(self._history) > self.history_limit:
                del self._history[: len(self._history) - self.history_limit]

    def history(self, limit: int = 100) -> dict:
        with self._lock:
            try:
                limit = int(limit)
            except (TypeError, ValueError):
                limit = 100
            if limit <= 0:
                events: list[dict] = []
            else:
                events = [dict(item) for item in self._history[-limit:]]
            return {
                "count": len(events),
                "total": len(self._history),
                "events": events,
            }

    def pending(self) -> dict:
        entries = self.store.pending_repairs()
        return {"count": len(entries), "repairs": entries}

    # ------------------------------------------------------ badge detection
    def mark_bad_replica(
        self,
        chunk_id: str,
        dn_id: str,
        reason: str,
        *,
        expected=None,
        actual=None,
        source: str = "report",
    ) -> dict:
        chunk_id = str(chunk_id)
        dn_id = str(dn_id)
        with self._lock:
            current = self.store.get_replicas(chunk_id)
            replicas = list(current.get("replicas") or [])
            pending = list(current.get("pending_replicas") or [])
            if dn_id not in replicas and dn_id not in pending:
                return {
                    "marked": False,
                    "chunk_id": chunk_id,
                    "dn_id": dn_id,
                    "event": None,
                }
            marked = dn_id in replicas
            updated = (
                self.store.mark_chunk_pending(chunk_id, [dn_id])
                if marked
                else current
            )
            event = {
                "ts": time.time(),
                "action": "detected_bad_replica",
                "chunk_id": chunk_id,
                "dn_id": dn_id,
                "reason": reason,
                "expected": expected,
                "actual": actual,
                "source": source,
                "replicas_after": list(updated.get("replicas") or []),
                "pending_replicas": list(
                    updated.get("pending_replicas") or []
                ),
            }
            self._record_event(event)
            self.logger.warning(
                "detected bad replica chunk=%s dn=%s reason=%s source=%s "
                "expected=%s actual=%s remaining_replicas=%s pending=%s",
                chunk_id, dn_id, reason, source, expected, actual,
                event["replicas_after"], event["pending_replicas"],
            )
            return {
                "marked": marked,
                "chunk_id": chunk_id,
                "dn_id": dn_id,
                "event": event,
            }

    # ------------------------------------------------------------ reconcile
    def reconcile(self) -> dict:
        with self._lock:
            repaired: list[dict] = []
            failed: list[dict] = []
            for entry in self.store.pending_repairs():
                chunk_id = str(entry["chunk_id"])
                replicas = list(entry.get("replicas") or [])
                pending = [
                    dn_id
                    for dn_id in (entry.get("pending_replicas") or [])
                    if dn_id not in replicas
                ]
                if not pending:
                    continue
                alive = self.membership.alive_endpoints()
                sources = [dn_id for dn_id in replicas if dn_id in alive]
                if not sources:
                    for target in pending:
                        failure = {
                            "chunk_id": chunk_id,
                            "target": target,
                            "reason": "no alive source replica",
                        }
                        failed.append(failure)
                        self._record_event(
                            {
                                "ts": time.time(),
                                "action": "repair_failed",
                                **failure,
                            }
                        )
                    continue

                remaining: list[str] = []
                healed_any = False
                for target in pending:
                    if target not in alive:
                        failure = {
                            "chunk_id": chunk_id,
                            "target": target,
                            "reason": "target data node is not alive",
                        }
                        remaining.append(target)
                        failed.append(failure)
                        continue
                    target_ep = alive[target]
                    success_source: str | None = None
                    last_error = "no source attempted"
                    for source in sources:
                        source_ep = alive[source]
                        client = RPCClient(
                            f"mds.repair.{source}->{target}",
                            source_ep["host"],
                            source_ep["port"],
                            timeout=self.timeout,
                        )
                        try:
                            reply = client.call(
                                "replicate_chunk",
                                chunk_id=chunk_id,
                                target={
                                    "dn_id": target,
                                    "host": target_ep["host"],
                                    "port": target_ep["port"],
                                },
                            )
                            ack = (
                                reply.get("replicas")
                                if isinstance(reply, dict)
                                else None
                            )
                            if (
                                isinstance(ack, list)
                                and ack
                                and target in ack
                                and reply.get("checksum") == entry.get("checksum")
                            ):
                                success_source = source
                                break
                            last_error = f"invalid repair ack: {reply!r}"
                        except Exception as exc:  # noqa: BLE001 - try next source
                            last_error = str(exc)
                            self.logger.warning(
                                "repair chunk %s %s -> %s failed: %s",
                                chunk_id, source, target, exc,
                            )
                        finally:
                            client.close()

                    if success_source is not None:
                        replicas.append(target)
                        healed_any = True
                        event = {
                            "ts": time.time(),
                            "action": "repaired",
                            "chunk_id": chunk_id,
                            "source": success_source,
                            "target": target,
                            "checksum": entry.get("checksum"),
                            "reason": "pending_repair",
                        }
                        repaired.append(
                            {
                                "chunk_id": chunk_id,
                                "source": success_source,
                                "target": target,
                                "checksum": entry.get("checksum"),
                            }
                        )
                        self._record_event(event)
                        self.logger.info(
                            "repaired chunk %s: %s -> %s (%s)",
                            chunk_id, success_source, target,
                            entry.get("checksum"),
                        )
                    else:
                        failure = {
                            "chunk_id": chunk_id,
                            "target": target,
                            "reason": last_error,
                        }
                        remaining.append(target)
                        failed.append(failure)
                        self._record_event(
                            {
                                "ts": time.time(),
                                "action": "repair_failed",
                                **failure,
                            }
                        )

                if healed_any:
                    self.store.update_chunk_replicas(
                        chunk_id, replicas, pending_replicas=remaining
                    )

            pending_count = len(self.store.pending_repairs())
            self.logger.info(
                "repair reconcile finished: repaired=%s failed=%s pending=%s",
                len(repaired), len(failed), pending_count,
            )
            return {
                "repaired": repaired,
                "failed": failed,
                "pending_count": pending_count,
            }

    # ---------------------------------------------------------------- scrub
    def _verify_on(self, dn_id: str, endpoint: dict, chunk_id: str) -> dict:
        client = RPCClient(
            f"mds.scrub.{dn_id}",
            endpoint["host"],
            endpoint["port"],
            timeout=self.timeout,
        )
        try:
            reply = client.call("verify_chunk", chunk_id=chunk_id)
        finally:
            client.close()
        if not isinstance(reply, dict):
            raise RuntimeError(f"invalid verify_chunk reply from {dn_id}: {reply!r}")
        return reply

    def scrub(self) -> dict:
        with self._lock:
            verified = 0
            detected: list[dict] = []
            verify_failures: list[dict] = []
            alive = self.membership.alive_endpoints()
            table = self.store.replica_table()["chunks"]
            for entry in table:
                chunk_id = str(entry["chunk_id"])
                replicas = list(entry.get("replicas") or [])
                for dn_id in replicas:
                    if dn_id not in alive:
                        continue
                    try:
                        reply = self._verify_on(
                            dn_id, alive[dn_id], chunk_id
                        )
                    except Exception as exc:  # noqa: BLE001 - record and continue
                        verify_failures.append(
                            {
                                "chunk_id": chunk_id,
                                "dn_id": dn_id,
                                "error": str(exc),
                            }
                        )
                        self.logger.warning(
                            "scrub verify failed chunk=%s dn=%s: %s",
                            chunk_id, dn_id, exc,
                        )
                        continue
                    verified += 1
                    if reply.get("ok"):
                        continue
                    reason = reply.get("reason") or (
                        "missing"
                        if not reply.get("present")
                        else "checksum_mismatch"
                    )
                    info = self.mark_bad_replica(
                        chunk_id,
                        dn_id,
                        reason,
                        expected=reply.get("expected"),
                        actual=reply.get("actual"),
                        source="scrub",
                    )
                    if info.get("event") is not None:
                        detected.append(info["event"])
            reconcile_result = self.reconcile()
            return {
                "verified": verified,
                "detected": detected,
                "verify_failures": verify_failures,
                "repaired": reconcile_result["repaired"],
                "failed": reconcile_result["failed"],
                "pending_count": reconcile_result["pending_count"],
            }
