"""Tests for the local Web console (D17 optional UI)."""
from __future__ import annotations

import json
import os
import threading
import unittest
import urllib.error
import urllib.parse
import urllib.request

from src.web.server import ConsoleBackend, make_http_server
from tests.fault_harness import FaultClusterTestCase


class WebConsoleTest(FaultClusterTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.web_cache_root = os.path.join(self.root, "webcache")
        self.web_pids = os.path.join(self.root, "run", "pids.json")
        self.backend = ConsoleBackend(
            host="127.0.0.1",
            mds_port=self.mds.port,
            dn_ports={"dn1": self.dn1.port, "dn2": self.dn2.port},
            log_dir=self.log_dir,
            cache_root=self.web_cache_root,
            pids_file=self.web_pids,
        )
        self.addCleanup(self.backend.close)
        self.httpd = make_http_server(self.backend, "127.0.0.1", 0)
        self.http_port = self.httpd.server_address[1]
        self.http_thread = threading.Thread(
            target=self.httpd.serve_forever,
            name="web-console-test",
            daemon=True,
        )
        self.http_thread.start()

        def stop_http() -> None:
            self.httpd.shutdown()
            self.http_thread.join(timeout=3.0)
            self.httpd.server_close()

        self.addCleanup(stop_http)

    def _request_raw(self, method: str, path: str, payload=None, raw_body=None):
        url = f"http://127.0.0.1:{self.http_port}{path}"
        data = None
        headers = {}
        if raw_body is not None:
            data = raw_body
            headers["Content-Type"] = "application/json"
        elif payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                status = response.status
                body = response.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            status = exc.code
            body = exc.read().decode("utf-8")
        return status, body

    def _request_json(self, method: str, path: str, payload=None):
        status, body = self._request_raw(method, path, payload=payload)
        return status, json.loads(body)

    def _get_ok(self, path: str):
        status, data = self._request_json("GET", path)
        self.assertEqual(status, 200, data)
        self.assertTrue(data["ok"], data)
        return data["result"]

    def _post_ok(self, path: str, payload=None):
        status, data = self._request_json("POST", path, payload or {})
        self.assertEqual(status, 200, data)
        self.assertTrue(data["ok"], data)
        return data["result"]

    # -------------------------------------------------------------- pages
    def test_index_status_logs_and_validation(self) -> None:
        status, html = self._request_raw("GET", "/")
        self.assertEqual(status, 200)
        self.assertIn("分布式文件系统 Web 控制台", html)
        self.assertIn('id="dnCards"', html)
        self.assertIn("/api/status", html)

        data = self._get_ok("/api/status")
        self.assertEqual(data["mds"]["role"], "mds")
        self.assertTrue(data["dns_pings"]["dn1"]["ok"])
        self.assertTrue(data["dns_pings"]["dn2"]["ok"])
        self.assertEqual(data["dn_monitor"]["alive"], ["dn1", "dn2"])
        self.assertEqual(data["pending_repairs"]["count"], 0)
        self.assertIn("events", data["repair_history"])
        self.assertIsNotNone(data["replica_table"])
        self.assertEqual(data["errors"], {})

        replicas = self._get_ok("/api/replicas")
        self.assertEqual(replicas["count"], 0)
        repairs = self._get_ok("/api/repairs")
        self.assertEqual(repairs["pending"]["count"], 0)
        self.assertIn("history", repairs)

        logs = self._get_ok("/api/logs?component=mds&limit=20")
        self.assertEqual(logs["component"], "mds")
        self.assertIn("lines", logs)

        status, err = self._request_json("GET", "/api/logs?component=../secret")
        self.assertEqual(status, 400)
        self.assertEqual(err["error"]["code"], "BAD_REQUEST")
        status, err = self._request_json("GET", "/api/ops?client=bad/name")
        self.assertEqual(status, 400)
        self.assertEqual(err["error"]["code"], "BAD_REQUEST")
        status, err = self._request_json("GET", "/api/no-such-endpoint")
        self.assertEqual(status, 404)

    # ---------------------------------------------------------- file APIs
    def test_file_operations_cache_and_logs(self) -> None:
        mkdir = self._post_ok("/api/mkdir", {"path": "/web", "client": "webA"})
        self.assertEqual(mkdir["kind"], "dir")
        touch = self._post_ok("/api/touch", {"path": "/web/a.txt", "client": "webA"})
        self.assertEqual(touch["version"], 0)
        self.assertEqual(touch["kind"], "file")

        payload = "hello from web console\n第二行"
        written = self._post_ok(
            "/api/write",
            {"path": "/web/a.txt", "content": payload, "client": "webA"},
        )
        self.assertEqual(written["version"], 1)
        self.assertFalse(written["degraded"])
        self.assertEqual(written["size"], len(payload.encode("utf-8")))

        info = self._get_ok(
            "/api/stat?path=/web/a.txt&client=webA"
        )
        self.assertEqual(info["version"], 1)
        self.assertEqual(len(info["chunks"]), 1)
        self.assertEqual(len(info["chunks"][0]["replicas"]), 2)

        listing = self._get_ok("/api/ls?path=/web&client=webA")
        self.assertEqual([item["name"] for item in listing["entries"]], ["a.txt"])

        first = self._get_ok("/api/read?path=/web/a.txt&client=webA")
        self.assertEqual(first["content"], payload)
        self.assertFalse(first["is_binary"])
        second = self._get_ok("/api/read?path=/web/a.txt&client=webA")
        self.assertEqual(second["content"], payload)

        status_data = self._get_ok("/api/status")
        client_stats = status_data["web_clients"]["webA"]
        self.assertTrue(client_stats["push_registered"])
        cache = client_stats["cache"]
        self.assertGreaterEqual(cache["misses"], 1)
        self.assertGreaterEqual(cache["hits"], 1)
        self.assertGreaterEqual(cache["stores"], 1)
        self.assertGreater(cache["hit_rate"], 0.0)
        self.assertIn("webA", status_data["web_clients"])

        ops = self._get_ok("/api/ops?client=webA&limit=50")
        ops_entries = ops["entries"]
        read_entries = [entry for entry in ops_entries if entry["op"] == "read"]
        self.assertEqual(len(read_entries), 2)
        self.assertEqual(read_entries[0]["detail"]["cache"], "miss")
        self.assertEqual(read_entries[1]["detail"]["cache"], "hit")
        write_entries = [entry for entry in ops_entries if entry["op"] == "write"]
        self.assertEqual(len(write_entries), 1)
        self.assertIn("lease_id", write_entries[0]["detail"])
        self.assertEqual(write_entries[0]["detail"]["inode"], info["id"])

        removed = self._post_ok("/api/rm", {"path": "/web/a.txt", "client": "webA"})
        self.assertEqual(removed["kind"], "file")
        self._post_ok("/api/rm", {"path": "/web", "client": "webA"})

        status, err = self._request_json(
            "GET", "/api/stat?path=/web/a.txt&client=webA"
        )
        self.assertEqual(status, 400)
        self.assertFalse(err["ok"])
        self.assertEqual(err["error"]["code"], "NotFoundError")

        status, err = self._request_json(
            "POST", "/api/mkdir", {"path": "/x", "client": "bad/name"}
        )
        self.assertEqual(status, 400)
        self.assertEqual(err["error"]["code"], "BAD_REQUEST")

    def test_two_browser_clients_invalidation_push(self) -> None:
        self._post_ok(
            "/api/write",
            {"path": "/shared.txt", "content": "v1", "client": "webA"},
        )
        first = self._get_ok("/api/read?path=/shared.txt&client=webA")
        second = self._get_ok("/api/read?path=/shared.txt&client=webA")
        self.assertEqual(first["content"], "v1")
        self.assertEqual(second["content"], "v1")
        stats_before = self._get_ok("/api/status")["web_clients"]["webA"]
        self.assertGreaterEqual(stats_before["cache"]["hits"], 1)
        web_a_id = stats_before["client_id"]

        write_result = self._post_ok(
            "/api/write",
            {"path": "/shared.txt", "content": "v2-new", "client": "webB"},
        )
        notified = {
            item["client_id"]
            for item in write_result["invalidations"]["notified"]
        }
        self.assertIn(web_a_id, notified)

        stats_after = self._get_ok("/api/status")["web_clients"]["webA"]["cache"]
        self.assertGreaterEqual(stats_after["invalidations"], 1)
        self.assertEqual(stats_after["memory_entries"], 0)

        third = self._get_ok("/api/read?path=/shared.txt&client=webA")
        self.assertEqual(third["content"], "v2-new")
        ops = self._get_ok("/api/ops?client=webA&limit=50")["entries"]
        reads = [entry for entry in ops if entry["op"] == "read"]
        self.assertEqual(reads[-1]["detail"]["cache"], "miss")
        self.assertEqual(reads[-1]["detail"]["cache_reason"], "cold")

    # --------------------------------------------------- repair + fault API
    def test_repair_endpoint_and_fault_validation(self) -> None:
        self._post_ok(
            "/api/write",
            {"path": "/repair.bin", "content": "repair-via-web", "client": "webC"},
        )
        info = self._get_ok("/api/stat?path=/repair.bin&client=webC")
        chunk = info["chunks"][0]
        self.assertEqual(chunk["replicas"], ["dn1", "dn2"])
        path = os.path.join(self.dn1.store.chunks_dir, chunk["chunk_id"] + ".dat")
        with open(path, "rb") as fh:
            original = fh.read()
        with open(path, "wb") as fh:
            fh.write(bytes([original[0] ^ 0xFF]) + original[1:])

        result = self._post_ok("/api/repair_now", {})
        self.assertGreaterEqual(result["verified"], 2)
        self.assertTrue(
            any(
                event["chunk_id"] == chunk["chunk_id"]
                and event["dn_id"] == "dn1"
                and event["reason"] == "checksum_mismatch"
                for event in result["detected"]
            ),
            result,
        )
        self.assertTrue(
            any(
                item["chunk_id"] == chunk["chunk_id"] and item["target"] == "dn1"
                for item in result["repaired"]
            ),
            result,
        )
        self.assertEqual(result["pending_count"], 0)
        self.assertTrue(self.dn1.store.verify_chunk(chunk["chunk_id"])["ok"])

        repairs = self._get_ok("/api/repairs")
        actions = [event["action"] for event in repairs["history"]["events"]]
        self.assertIn("detected_bad_replica", actions)
        self.assertIn("repaired", actions)
        entry = self._mds().call("get_replicas", chunk_id=chunk["chunk_id"])
        self.assertEqual(entry["state"], "healthy")

        status, err = self._request_json("POST", "/api/kill_dn", {"name": "dn9"})
        self.assertEqual(status, 400)
        self.assertEqual(err["error"]["code"], "BAD_REQUEST")
        status, err = self._request_json("POST", "/api/start_dn", {"name": "dn9"})
        self.assertEqual(status, 400)
        self.assertEqual(err["error"]["code"], "BAD_REQUEST")
        status, err = self._request_json("POST", "/api/kill_dn", {"name": "dn1"})
        self.assertEqual(status, 400)
        self.assertIn("no pid entry", err["error"]["message"])

        status, body = self._request_raw(
            "POST", "/api/mkdir", raw_body=b"not-json"
        )
        self.assertEqual(status, 400)
        self.assertEqual(json.loads(body)["error"]["code"], "BAD_REQUEST")


if __name__ == "__main__":
    unittest.main()
