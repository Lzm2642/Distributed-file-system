"""Central configuration for all processes.

Every value can be overridden with an environment variable so that scripts and
tests can start several instances on one machine without editing code.
"""
from __future__ import annotations

import os

PROJECT_ROOT = os.path.dirname(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
)

DEFAULT_HOST = os.environ.get("DFS_HOST", "127.0.0.1")

LOG_DIR = os.environ.get("DFS_LOG_DIR", os.path.join(PROJECT_ROOT, "logs"))
DATA_DIR = os.environ.get("DFS_DATA_DIR", os.path.join(PROJECT_ROOT, "data"))
CACHE_DIR = os.environ.get("DFS_CACHE_DIR", os.path.join(PROJECT_ROOT, "cache"))
RUN_DIR = os.environ.get("DFS_RUN_DIR", os.path.join(PROJECT_ROOT, "run"))
MDS_DATA_DIR = os.environ.get("DFS_MDS_DATA", os.path.join(DATA_DIR, "mds"))
DN_ROOT = os.environ.get("DFS_DN_ROOT", os.path.join(DATA_DIR, "dn"))
MAX_CHUNK_BYTES = int(os.environ.get("DFS_MAX_CHUNK_BYTES", str(8 * 1024 * 1024)))


def dn_data_dir(dn_id: str) -> str:
    """Default on-disk directory for one data node."""
    return os.path.join(DN_ROOT, dn_id)

RPC_TIMEOUT = float(os.environ.get("DFS_RPC_TIMEOUT", "5.0"))
MAX_FRAME_BYTES = int(os.environ.get("DFS_MAX_FRAME_BYTES", str(32 * 1024 * 1024)))

MDS_PORT = int(os.environ.get("DFS_MDS_PORT", "8000"))
DN_PORTS = {
    "dn1": int(os.environ.get("DFS_DN1_PORT", "8001")),
    "dn2": int(os.environ.get("DFS_DN2_PORT", "8002")),
}
CLIENT_PORTS = {
    "client1": int(os.environ.get("DFS_CLIENT1_PORT", "8011")),
    "client2": int(os.environ.get("DFS_CLIENT2_PORT", "8012")),
}

DEFAULT_REPLICATION = 2
CHUNK_SIZE = int(os.environ.get("DFS_CHUNK_SIZE", str(1024 * 1024)))
LEASE_TTL_SECONDS = float(os.environ.get("DFS_LEASE_TTL", "10.0"))
LEASE_SWEEP_INTERVAL = float(os.environ.get("DFS_LEASE_SWEEP_INTERVAL", "0.5"))
LEASE_RETRY_TIMEOUT = float(os.environ.get("DFS_LEASE_RETRY_TIMEOUT", "5.0"))
LEASE_RETRY_POLL = float(os.environ.get("DFS_LEASE_RETRY_POLL", "0.05"))
CACHE_TTL_SECONDS = float(os.environ.get("DFS_CACHE_TTL", "5.0"))
CACHE_CAPACITY = int(os.environ.get("DFS_CACHE_CAPACITY", "8"))
PARALLEL_WORKERS = int(os.environ.get("DFS_PARALLEL_WORKERS", "4"))
INVALIDATE_TIMEOUT = float(os.environ.get("DFS_INVALIDATE_TIMEOUT", "1.0"))

HEARTBEAT_INTERVAL = float(os.environ.get("DFS_HEARTBEAT_INTERVAL", "1.0"))
HEARTBEAT_MISS_LIMIT = int(os.environ.get("DFS_HEARTBEAT_MISSES", "3"))
REPAIR_TIMEOUT = float(os.environ.get("DFS_REPAIR_TIMEOUT", "5.0"))


def ensure_dir(path: str) -> str:
    """Create *path* if it does not exist and return it."""
    os.makedirs(path, exist_ok=True)
    return path
