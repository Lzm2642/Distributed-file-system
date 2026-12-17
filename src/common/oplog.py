"""Structured operation log shared by the client commands.

Each line is one JSON object with the fixed fields required by the report:

    {"ts": "...", "pid": 1234, "op": "write", "file": "/a.txt",
     "ver": 1, "result": "OK", "detail": {...}}

Failures are logged with ``"result": "ERROR:<code>: <message>"`` so a single
file (``logs/ops-<name>.log``) shows both successful and failed operations.
"""
from __future__ import annotations

import json
import logging
import os
import threading
from datetime import datetime

from src.common.config import LOG_DIR


class OperationLog:
    def __init__(self, name: str, log_dir: str = LOG_DIR) -> None:
        os.makedirs(log_dir, exist_ok=True)
        self.path = os.path.join(log_dir, f"ops-{name}.log")
        self._lock = threading.Lock()
        self._logger = logging.getLogger("ops")

    def record(
        self,
        *,
        op: str,
        path: str,
        version: int | None,
        result: str,
        **detail,
    ) -> dict:
        now = datetime.now()
        entry = {
            "ts": now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}",
            "pid": os.getpid(),
            "op": op,
            "file": path,
            "ver": version,
            "result": result,
        }
        if detail:
            entry["detail"] = detail
        line = json.dumps(entry, ensure_ascii=False, separators=(",", ":"), default=str)
        with self._lock:
            with open(self.path, "a", encoding="utf-8", newline="\n") as fh:
                fh.write(line + "\n")
                fh.flush()
                os.fsync(fh.fileno())
        self._logger.info("OP %s", line)
        return entry
