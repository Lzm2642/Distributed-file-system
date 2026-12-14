"""Deterministic fault injection for delay and drop experiments.

Faults are injected on the server side right before a handler is executed, so
one environment variable is enough to exercise the recovery paths of the
whole system:

    RPC_FAULT_DELAY_MS=200     add a fixed delay to every request
    RPC_FAULT_JITTER_MS=100    add a uniform random extra delay
    RPC_FAULT_DROP_RATE=0.1    drop 10% of the matching requests
    RPC_FAULT_DROP_METHODS=a,b only drop these methods
    RPC_FAULT_SEED=42          make the drop pattern reproducible

A dropped request is simulated by closing the connection without answering.
The client therefore observes a connection error, which is exactly what a
lost packet looks like at the RPC boundary.
"""
from __future__ import annotations

import os
import random
import threading
from dataclasses import dataclass, field


@dataclass
class FaultConfig:
    delay_ms: float = 0.0
    jitter_ms: float = 0.0
    drop_rate: float = 0.0
    drop_methods: tuple[str, ...] = ()
    seed: int | None = None
    _rng: random.Random = field(init=False, repr=False, compare=False)
    _lock: threading.Lock = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        self._rng = random.Random(self.seed)
        self._lock = threading.Lock()

    @classmethod
    def from_env(cls) -> "FaultConfig":
        def _float(name: str, default: float = 0.0) -> float:
            raw = os.environ.get(name, "").strip()
            return float(raw) if raw else default

        methods = tuple(
            item.strip()
            for item in os.environ.get("RPC_FAULT_DROP_METHODS", "").split(",")
            if item.strip()
        )
        seed_raw = os.environ.get("RPC_FAULT_SEED", "").strip()
        return cls(
            delay_ms=_float("RPC_FAULT_DELAY_MS"),
            jitter_ms=_float("RPC_FAULT_JITTER_MS"),
            drop_rate=_float("RPC_FAULT_DROP_RATE"),
            drop_methods=methods,
            seed=int(seed_raw) if seed_raw else None,
        )

    @property
    def enabled(self) -> bool:
        return bool(self.delay_ms or self.jitter_ms or self.drop_rate)

    def applies_to(self, method: str) -> bool:
        return self.drop_rate > 0 and (
            not self.drop_methods or method in self.drop_methods
        )

    def plan(self, method: str) -> tuple[float, bool]:
        """Return ``(delay_seconds, should_drop)`` for one request."""
        delay_s = 0.0
        if self.delay_ms > 0:
            delay_s = self.delay_ms / 1000.0
            if self.jitter_ms > 0:
                with self._lock:
                    delay_s += self._rng.uniform(0.0, self.jitter_ms / 1000.0)
        drop = False
        if self.applies_to(method):
            with self._lock:
                drop = self._rng.random() < self.drop_rate
        return delay_s, drop

    def describe(self) -> str:
        if not self.enabled:
            return "fault injection disabled"
        methods = ",".join(self.drop_methods) if self.drop_methods else "all"
        return (
            f"delay={self.delay_ms}ms jitter={self.jitter_ms}ms "
            f"drop_rate={self.drop_rate} drop_methods={methods} seed={self.seed}"
        )
