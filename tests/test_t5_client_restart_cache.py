"""T5: client restart reuses disk cache; later write invalidates by version."""
from __future__ import annotations

import os
import unittest

from tests.fault_harness import FaultClusterTestCase


class T5ClientRestartCacheTest(FaultClusterTestCase):
    def test_t5_client_restart_reuses_cache_and_version_check_misses(self) -> None:
        cache_dir = os.path.join(self.root, "cache-t5")
        writer = self._client("t5-writer")
        writer.write("/t5.bin", b"t5-version-one")
        info = writer.stat("/t5.bin")

        first = self._client("t5-client-1", cache_dir=cache_dir)
        self.assertEqual(first.read("/t5.bin"), b"t5-version-one")
        first.close()
        meta_path = os.path.join(
            cache_dir, f"v{info['version']}", f"inode-{info['id']}.json"
        )
        bin_path = os.path.join(
            cache_dir, f"v{info['version']}", f"inode-{info['id']}.bin"
        )
        self.assertTrue(os.path.exists(meta_path))
        self.assertTrue(os.path.exists(bin_path))

        second = self._client("t5-client-2", cache_dir=cache_dir)
        self.assertEqual(second.read("/t5.bin"), b"t5-version-one")
        reads = [entry for entry in self._ops("t5-client-2") if entry["op"] == "read"]
        self.assertEqual(reads[0]["detail"]["cache"], "hit")
        self.assertEqual(reads[0]["detail"]["cache_source"], "disk")
        second.close()

        writer.write("/t5.bin", b"t5-version-two-updated")
        third = self._client("t5-client-3", cache_dir=cache_dir)
        self.assertEqual(third.read("/t5.bin"), b"t5-version-two-updated")
        reads3 = [entry for entry in self._ops("t5-client-3") if entry["op"] == "read"]
        self.assertEqual(reads3[0]["result"], "OK")
        self.assertEqual(reads3[0]["ver"], 2)
        self.assertEqual(reads3[0]["detail"]["cache"], "miss")
        self.assertEqual(reads3[0]["detail"]["cache_source"], "dn")
        self.assertEqual(reads3[0]["detail"]["cache_reason"], "version_mismatch")


if __name__ == "__main__":
    unittest.main()
