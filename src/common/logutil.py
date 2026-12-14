"""Logging setup: one console handler plus one file per component."""
from __future__ import annotations

import logging
import os

from src.common.config import LOG_DIR

_FORMAT = "%(asctime)s %(levelname)-7s %(process)d %(name)s | %(message)s"


def setup_logging(
    component: str,
    *,
    log_dir: str = LOG_DIR,
    level: int = logging.INFO,
    console: bool = True,
) -> logging.Logger:
    """Configure the root logger once and return a logger for *component*.

    The file ``<log_dir>/<component>.log`` is appended to, which keeps the
    operation history across restarts (useful for the fault recovery tests).
    """
    os.makedirs(log_dir, exist_ok=True)
    root = logging.getLogger()
    if not getattr(root, "_dfs_configured", False):
        root.setLevel(level)
        formatter = logging.Formatter(_FORMAT)
        file_handler = logging.FileHandler(
            os.path.join(log_dir, f"{component}.log"), encoding="utf-8"
        )
        file_handler.setFormatter(formatter)
        root.addHandler(file_handler)
        if console:
            stream_handler = logging.StreamHandler()
            stream_handler.setFormatter(formatter)
            root.addHandler(stream_handler)
        root._dfs_configured = True  # type: ignore[attr-defined]
    return logging.getLogger(component)
