"""Length-prefixed JSON framing used by the RPC layer.

Wire format of one message::

    +----------------+---------------------------+
    | 4 bytes length | length bytes UTF-8 JSON   |
    | (big endian)   |                           |
    +----------------+---------------------------+

A persistent TCP connection carries any number of frames in both directions.
"""
from __future__ import annotations

import json
import socket
import struct

from src.common.config import MAX_FRAME_BYTES
from src.common.errors import ConnectionClosedError, FrameError

_HEADER = struct.Struct("!I")
_RECV_CHUNK = 64 * 1024


def encode_message(message: dict) -> bytes:
    """Serialise *message* and prefix it with its payload length."""
    try:
        payload = json.dumps(
            message, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise FrameError(f"message is not JSON serialisable: {exc}") from exc
    if len(payload) > MAX_FRAME_BYTES:
        raise FrameError(f"frame too large: {len(payload)} > {MAX_FRAME_BYTES}")
    return _HEADER.pack(len(payload)) + payload


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    chunks: list[bytes] = []
    remaining = size
    while remaining > 0:
        chunk = sock.recv(min(remaining, _RECV_CHUNK))
        if not chunk:
            raise ConnectionClosedError("peer closed the connection")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def recv_message(sock: socket.socket) -> dict:
    """Read exactly one frame from *sock* and decode it."""
    header = _recv_exact(sock, _HEADER.size)
    (length,) = _HEADER.unpack(header)
    if length == 0:
        raise FrameError("empty frame")
    if length > MAX_FRAME_BYTES:
        raise FrameError(f"frame too large: {length} > {MAX_FRAME_BYTES}")
    payload = _recv_exact(sock, length)
    try:
        message = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FrameError(f"invalid JSON payload: {exc}") from exc
    if not isinstance(message, dict):
        raise FrameError("message must be a JSON object")
    return message


def send_message(sock: socket.socket, message: dict) -> None:
    """Encode *message* and write the frame to *sock*."""
    sock.sendall(encode_message(message))
