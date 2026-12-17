"""Replica repair orchestration for degraded chunks.

A degraded write records the missing replicas in ``pending_replicas`` on the
chunk metadata and replica table. Once the target data node heartbeats again
and reports its inventory, ``reconcile`` copies each missing replica from a
live source DN (source DN reads local bytes and pushes to target DN, so data
does not flow through the MDS) and then clears ``pending_replicas``.
"""
from __future__ import annotations

import logging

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
    ) -> None:
        self.store = store
        self.membership = membership
        self.timeout = max(float(timeout), 0.1)
        self.logger = logger or logging.getLogger("mds.repair")

    def pending(self) -> dict:
        entries = self.store.pending_repairs()
        return {"count": len(entries), "repairs": entries}

    def reconcile(self) -> dict:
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
                failed.append(
                    {
                        "chunk_id": chunk_id,
                        "targets": list(pending),
                        "reason": "no alive source replica",
                    }
                )
                continue

            remaining: list[str] = []
            healed_any = False
            for target in pending:
                if target not in alive:
                    remaining.append(target)
                    failed.append(
                        {
                            "chunk_id": chunk_id,
                            "target": target,
                            "reason": "target data node is not alive",
                        }
                    )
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
                        ack = reply.get("replicas") if isinstance(reply, dict) else None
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
                    repaired.append(
                        {
                            "chunk_id": chunk_id,
                            "source": success_source,
                            "target": target,
                            "checksum": entry.get("checksum"),
                        }
                    )
                    self.logger.info(
                        "repaired chunk %s: %s -> %s (%s)",
                        chunk_id, success_source, target, entry.get("checksum"),
                    )
                else:
                    remaining.append(target)
                    failed.append(
                        {
                            "chunk_id": chunk_id,
                            "target": target,
                            "reason": last_error,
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
