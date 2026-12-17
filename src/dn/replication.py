"""Primary -> secondary chunk replication pipeline helpers.

A DN's ``put_chunk`` accepts an optional ``pipeline`` list. Each hop is a dict
``{"dn_id", "host", "port"}`` naming the next data node in the chain. The node
writes its own copy (fsync + checksum), then forwards the same request to the
next hop and waits for its ack before answering its own caller.
"""
from __future__ import annotations

from src.common.config import RPC_TIMEOUT
from src.dn.storage import DNError
from src.rpc.client import RPCClient


class ReplicationError(DNError):
    code = "REPLICATION_FAILED"


class InvalidPipelineError(DNError):
    code = "INVALID_PIPELINE"


def normalize_pipeline(pipeline, *, self_dn_id: str | None = None) -> list[dict]:
    if pipeline is None:
        return []
    if not isinstance(pipeline, list):
        raise InvalidPipelineError("pipeline must be a list of hop objects")
    hops: list[dict] = []
    seen: set[str] = set()
    for position, hop in enumerate(pipeline):
        if not isinstance(hop, dict):
            raise InvalidPipelineError(f"pipeline hop {position} must be an object")
        dn_id = hop.get("dn_id")
        host = hop.get("host")
        port = hop.get("port")
        if not isinstance(dn_id, str) or not dn_id:
            raise InvalidPipelineError(f"pipeline hop {position} needs a dn_id")
        if not isinstance(host, str) or not host:
            raise InvalidPipelineError(f"pipeline hop {position} needs a host")
        try:
            port = int(port)
        except (TypeError, ValueError) as exc:
            raise InvalidPipelineError(
                f"pipeline hop {position} has an invalid port: {port!r}"
            ) from exc
        if not 0 < port < 65536:
            raise InvalidPipelineError(f"pipeline hop {position} port out of range: {port}")
        if dn_id == self_dn_id or dn_id in seen:
            raise InvalidPipelineError(f"duplicate data node in pipeline: {dn_id}")
        seen.add(dn_id)
        hops.append({"dn_id": dn_id, "host": host, "port": port})
    return hops


def forward_put(
    self_dn_id: str,
    chunk_id: str,
    data_b64: str,
    checksum: str | None,
    pipeline: list[dict],
    *,
    timeout: float = RPC_TIMEOUT,
) -> dict:
    """Send one ``put_chunk`` to the next hop and validate its ack."""
    hop = pipeline[0]
    next_dn = hop["dn_id"]
    remaining = pipeline[1:]
    client = RPCClient(
        f"{self_dn_id}->{next_dn}",
        hop["host"],
        hop["port"],
        timeout=timeout,
    )
    try:
        reply = client.call(
            "put_chunk",
            chunk_id=chunk_id,
            data=data_b64,
            checksum=checksum,
            pipeline=remaining,
        )
    except Exception as exc:  # noqa: BLE001 - any downstream failure becomes a replication failure
        raise ReplicationError(
            f"replication {self_dn_id}->{next_dn} failed for chunk {chunk_id}: {exc}"
        ) from exc
    finally:
        client.close()

    if not isinstance(reply, dict):
        raise ReplicationError(
            f"replication {self_dn_id}->{next_dn} returned a non-object ack for {chunk_id}"
        )
    replicas = reply.get("replicas")
    if not isinstance(replicas, list) or not replicas or replicas[0] != next_dn:
        raise ReplicationError(
            f"replication {self_dn_id}->{next_dn} returned an invalid replica ack "
            f"for {chunk_id}: {replicas!r}"
        )
    if checksum is not None and str(reply.get("checksum", "")).lower() != str(checksum).lower():
        raise ReplicationError(
            f"replication {self_dn_id}->{next_dn} checksum mismatch for {chunk_id}: "
            f"expected {checksum}, got {reply.get('checksum')}"
        )
    if reply.get("chunk_id") not in (None, chunk_id):
        raise ReplicationError(
            f"replication {self_dn_id}->{next_dn} acked wrong chunk: {reply.get('chunk_id')!r}"
        )
    return reply
