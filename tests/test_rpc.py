"""Unit tests for the D1 RPC framework."""
from __future__ import annotations

import socket
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from src.common.errors import RPCConnectionError, RPCError, RPCTimeoutError, RemoteError
from src.rpc.client import RPCClient
from src.rpc.fault import FaultConfig
from src.rpc.server import RPCServer


def _register_standard_methods(server: RPCServer) -> None:
    @server.method
    def ping():
        return {"pong": True}

    @server.method
    def add(a, b):
        return a + b

    @server.method
    def fail():
        raise ValueError("intentional failure")

    @server.method
    def slow(seconds):
        time.sleep(seconds)
        return "finished"

    @server.method
    def payload(size):
        return {"data": "x" * size}


class RPCFrameworkTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = RPCServer("test", "127.0.0.1", 0)
        _register_standard_methods(self.server)
        self.server.start()
        self.addCleanup(self.server.stop)
        self.client = RPCClient("test-client", "127.0.0.1", self.server.port, timeout=2.0)
        self.addCleanup(self.client.close)

    # --------------------------------------------------------------- basics
    def test_call_returns_result(self) -> None:
        self.assertEqual(self.client.call("ping"), {"pong": True})

    def test_call_with_kwargs(self) -> None:
        self.assertEqual(self.client.call("add", a=2, b=40), 42)

    def test_call_with_params_dict(self) -> None:
        self.assertEqual(self.client.call("add", {"a": 1, "b": 2}), 3)

    def test_persistent_connection(self) -> None:
        for expected in range(5):
            self.assertEqual(self.client.call("add", a=expected, b=1), expected + 1)

    def test_large_payload_roundtrip(self) -> None:
        size = 512 * 1024
        result = self.client.call("payload", size=size, timeout=10.0)
        self.assertEqual(len(result["data"]), size)

    def test_unknown_method(self) -> None:
        with self.assertRaises(RemoteError) as ctx:
            self.client.call("does-not-exist")
        self.assertEqual(ctx.exception.code, "NO_SUCH_METHOD")

    def test_remote_exception_propagates(self) -> None:
        with self.assertRaises(RemoteError) as ctx:
            self.client.call("fail")
        self.assertEqual(ctx.exception.code, "ValueError")
        self.assertIn("intentional failure", str(ctx.exception))
        self.assertIsNotNone(ctx.exception.remote_traceback)

    def test_bad_arguments_reported(self) -> None:
        with self.assertRaises(RemoteError) as ctx:
            self.client.call("add", a=1)
        self.assertEqual(ctx.exception.code, "TypeError")

    # -------------------------------------------------------------- failures
    def test_timeout_then_reconnect(self) -> None:
        with self.assertRaises(RPCTimeoutError):
            self.client.call("slow", seconds=0.8, timeout=0.3)
        # The next call must transparently reconnect and succeed.
        self.assertEqual(self.client.call("ping"), {"pong": True})

    def test_connect_failure(self) -> None:
        probe = socket.socket()
        probe.bind(("127.0.0.1", 0))
        closed_port = probe.getsockname()[1]
        probe.close()
        client = RPCClient("closed", "127.0.0.1", closed_port, timeout=1.0)
        self.addCleanup(client.close)
        with self.assertRaises(RPCConnectionError):
            client.call("ping")

    def test_concurrent_clients(self) -> None:
        def worker(index: int) -> list[int]:
            client = RPCClient(
                f"worker-{index}", "127.0.0.1", self.server.port, timeout=5.0
            )
            try:
                return [client.call("add", a=index, b=offset) for offset in range(10)]
            finally:
                client.close()

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(worker, range(8)))
        for index, values in enumerate(results):
            self.assertEqual(values, [index + offset for offset in range(10)])

    # ------------------------------------------------------- fault injection
    def test_fault_delay(self) -> None:
        server = RPCServer(
            "delay-test", "127.0.0.1", 0, fault=FaultConfig(delay_ms=300)
        )
        _register_standard_methods(server)
        server.start()
        self.addCleanup(server.stop)
        client = RPCClient("delay-client", "127.0.0.1", server.port, timeout=2.0)
        self.addCleanup(client.close)

        started = time.monotonic()
        self.assertEqual(client.call("ping"), {"pong": True})
        self.assertGreaterEqual(time.monotonic() - started, 0.28)

    def test_fault_drop_closes_connection(self) -> None:
        server = RPCServer(
            "drop-test",
            "127.0.0.1",
            0,
            fault=FaultConfig(drop_rate=1.0, seed=11),
        )
        _register_standard_methods(server)
        server.start()
        self.addCleanup(server.stop)
        client = RPCClient("drop-client", "127.0.0.1", server.port, timeout=2.0)
        self.addCleanup(client.close)

        with self.assertRaises(RPCError):
            client.call("ping")

        # Disabling the fault must make the system usable again.
        server.set_fault(FaultConfig())
        self.assertEqual(client.call("ping"), {"pong": True})

    def test_fault_drop_selected_method_only(self) -> None:
        server = RPCServer(
            "drop-method-test",
            "127.0.0.1",
            0,
            fault=FaultConfig(drop_rate=1.0, drop_methods=("ping",), seed=3),
        )
        _register_standard_methods(server)
        server.start()
        self.addCleanup(server.stop)
        client = RPCClient("drop-method-client", "127.0.0.1", server.port, timeout=2.0)
        self.addCleanup(client.close)

        self.assertEqual(client.call("add", a=1, b=1), 2)
        with self.assertRaises(RPCError):
            client.call("ping")
        self.assertEqual(client.call("add", a=2, b=2), 4)


class FaultConfigTest(unittest.TestCase):
    def test_disabled_by_default(self) -> None:
        config = FaultConfig()
        self.assertFalse(config.enabled)
        self.assertEqual(config.describe(), "fault injection disabled")

    def test_drop_plan_is_reproducible(self) -> None:
        plans = []
        for _ in range(2):
            config = FaultConfig(drop_rate=0.5, seed=42)
            plans.append([config.plan("ping")[1] for _ in range(20)])
        self.assertEqual(plans[0], plans[1])

    def test_drop_methods_filter(self) -> None:
        config = FaultConfig(drop_rate=1.0, drop_methods=("ping",))
        self.assertFalse(config.applies_to("add"))
        self.assertTrue(config.applies_to("ping"))


if __name__ == "__main__":
    unittest.main()
