"""WAL and snapshot primitives for the metadata server.

Durability model
----------------
* Every mutation is appended to ``wal.log`` as one JSON line and fsync'ed
  before the RPC call returns.
* A snapshot of the whole namespace is written atomically (temp file +
  ``os.replace``) and then the WAL is truncated. The snapshot stores the
  sequence number it covers, so WAL records at or below it are ignored.
* On startup: load the snapshot, replay WAL records with ``seq > snapshot.seq``,
  then checkpoint again so the WAL starts empty.

A crash can therefore lose at most the requests that were not acknowledged.
A corrupt WAL tail is detected during replay and truncated, keeping every
record before the corruption.
"""
from __future__ import annotations

import json
import logging
import os

logger = logging.getLogger(__name__)

SNAPSHOT_VERSION = 1


class SnapshotError(Exception):
    """The snapshot file exists but cannot be trusted."""


class WalLog:
    """Append-only JSON-lines journal with fsync and tail-corruption repair."""

    def __init__(self, path: str, *, fsync: bool = True) -> None:
        self.path = path
        self.fsync = fsync
        self.last_seq = 0
        self._fh = open(path, "a", encoding="utf-8", newline="\n")

    def append(self, record: dict) -> None:
        line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
        self._fh.write(line + "\n")
        self._fh.flush()
        if self.fsync:
            os.fsync(self._fh.fileno())
        self.last_seq = int(record.get("seq", self.last_seq))

    def replay(self) -> list[dict]:
        """Read all intact records, truncating a corrupt tail if necessary."""
        records: list[dict] = []
        if not os.path.exists(self.path):
            return records

        bad_tail = False
        good_offset = 0
        offset = 0
        with open(self.path, "rb") as fh:
            while True:
                raw = fh.readline()
                if not raw:
                    break
                offset += len(raw)
                if not raw.strip():
                    good_offset = offset
                    continue
                try:
                    record = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    bad_tail = True
                    logger.warning(
                        "corrupt WAL tail in %s at offset %d (%s)", self.path, good_offset, exc
                    )
                    break
                if not isinstance(record, dict):
                    bad_tail = True
                    logger.warning(
                        "non-object WAL record in %s at offset %d", self.path, good_offset
                    )
                    break
                records.append(record)
                good_offset = offset

        if bad_tail:
            self._fh.close()
            with open(self.path, "r+b") as fh:
                fh.truncate(good_offset)
            self._fh = open(self.path, "a", encoding="utf-8", newline="\n")
            logger.warning("truncated %s to %d bytes", self.path, good_offset)

        self.last_seq = max(
            [self.last_seq] + [int(record.get("seq", 0)) for record in records]
        )
        return records

    def reset(self) -> None:
        """Truncate the journal (used right after a snapshot is written)."""
        self._fh.close()
        with open(self.path, "w", encoding="utf-8", newline="\n"):
            pass
        self._fh = open(self.path, "a", encoding="utf-8", newline="\n")
        self.last_seq = 0

    def close(self) -> None:
        try:
            self._fh.close()
        except Exception:  # noqa: BLE001 - best effort during shutdown
            pass


def save_snapshot(path: str, payload: dict) -> None:
    """Atomically replace *path* with *payload* (temp file + os.replace)."""
    directory = os.path.dirname(path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    tmp_path = f"{path}.tmp"
    with open(tmp_path, "w", encoding="utf-8", newline="\n") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, path)


def load_snapshot(path: str) -> dict | None:
    if not os.path.exists(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except (OSError, json.JSONDecodeError) as exc:
        raise SnapshotError(f"cannot read snapshot {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise SnapshotError(f"snapshot {path} is not a JSON object")
    if data.get("version") != SNAPSHOT_VERSION:
        raise SnapshotError(
            f"snapshot {path} has unsupported version {data.get('version')!r}"
        )
    return data
