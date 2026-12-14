"""End-to-end RPC tests for the D4 data node."""
from __future__ import annotations

import base64
import hashlib
import os
import tempfile
import unittest

from src.common.errors import RemoteError
from src.dn.server import build_server
from src.rpc.client import RPCClient


class DataNodeRPCTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.data_dir = os.path.join(self.tmp.name, "dn1")

    def _start_server(self, dn_id: str = "dn1"):
        server = build_server(dn_id, "127.0.0.1", 0, data_dir=self.data_dir)
        server.start()
        return server

    def _client(self, server) -> RPCClient:
        client = RPCClient("dn-test", "127.0.0.1", server.port, timeout=5.0)
        self.addCleanup(client.close)
        return client

    def test_put_get_over_rpc(self) -> None:
        server = self._start_server()
        self.addCleanup(server.stop)
        self.addCleanup(server.store.close)
        client = self._client(server)

        payload = b"\x00\xffbinary-payload" * 50
        encoded = base64.b64encode(payload).decode("ascii")
        digest = hashlib.sha256(payload).hexdigest()

        meta = client.call("put_chunk", chunk_id="c1", data=encoded, checksum=digest)
        self.assertEqual(meta["size"], len(payload))
        self.assertEqual(meta["checksum"], digest)

        result = client.call("get_chunk", chunk_id="c1")
        self.assertEqual(base64.b64decode(result["data"]), payload)
        self.assertEqual(result["checksum"], digest)

        self.assertEqual(client.call("list_chunks")["count"], 1)
        self.assertEqual(client.call("inventory")["count"], 1)
        ping = client.call("ping")
        self.assertEqual(ping["chunks"], 1)
        self.assertEqual(ping["total_bytes"], len(payload))

        client.call("delete_chunk", chunk_id="c1")
        with self.assertRaises(RemoteError) as ctx:
            client.call("get_chunk", chunk_id="c1")
        self.assertEqual(ctx.exception.code, "ChunkNotFoundError")

    def test_chunks_survive_server_restart(self) -> None:
        server1 = self._start_server()
        client = self._client(server1)
        payload = b"restart-payload"
        client.call(
            "put_chunk",
            chunk_id="persist",
            data=base64.b64encode(payload).decode("ascii"),
        )
        client.close()
        server1.stop()
        server1.store.close()

        server2 = self._start_server()
        self.addCleanup(server2.stop)
        self.addCleanup(server2.store.close)
        client2 = self._client(server2)
        result = client2.call("get_chunk", chunk_id="persist")
        self.assertEqual(base64.b64decode(result["data"]), payload)

    def test_error_mapping(self) -> None:
        server = self._start_server()
        self.addCleanup(server.stop)
        self.addCleanup(server.store.close)
        client = self._client(server)

        with self.assertRaises(RemoteError) as ctx:
            client.call("put_chunk", chunk_id="../escape", data="eA==")
        self.assertEqual(ctx.exception.code, "InvalidChunkIdError")

        with self.assertRaises(RemoteError) as ctx:
            client.call("put_chunk", chunk_id="c1", data="!!!not-base64!!!")
        self.assertEqual(ctx.exception.code, "InvalidChunkDataError")

        payload = b"abc"
        encoded = base64.b64encode(payload).decode("ascii")
        with self.assertRaises(RemoteError) as ctx:
            client.call(
                "put_chunk", chunk_id="c1", data=encoded, checksum="0" * 64
            )
        self.assertEqual(ctx.exception.code, "ChecksumMismatchError")

        with self.assertRaises(RemoteError) as ctx:
            client.call("put_chunk", chunk_id="c2", data=123)
        self.assertEqual(ctx.exception.code, "InvalidChunkDataError")


if __name__ == "__main__":
    unittest.main()
