import json
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "app", "src", "streaming", "connectors", "sinks"))
import adls_batching as ab  # noqa: E402

TS = 1_767_225_600_123_456  # 2026-01-01T00:00:00.123456Z


class FakeFile:
    def __init__(self, store, path):
        self.store, self.path = store, path

    def upload_data(self, data, overwrite=False):
        if not overwrite and self.path in self.store:
            raise FileExistsError(self.path)
        self.store[self.path] = data


class FakeFS:
    def __init__(self):
        self.store = {}

    def get_file_client(self, path):
        return FakeFile(self.store, path)


class Tests(unittest.TestCase):
    def test_partition_path_utc(self):
        self.assertEqual(ab.partition_path(TS), "year=2026/month=01/day=01/hour=00")

    def test_file_path_deterministic(self):
        self.assertEqual(
            ab.file_path(TS, 3, 7),
            f"year=2026/month=01/day=01/hour=00/part-003-007-{TS}.jsonl",
        )

    def test_strip_schema(self):
        raw = json.dumps({"schema": {"x": 1}, "payload": {"a": 1}, "valid": "VALID"})
        out = json.loads(ab.to_jsonl_line(raw, True))
        self.assertNotIn("schema", out)
        self.assertEqual(out["payload"], {"a": 1})
        self.assertIn("schema", json.loads(ab.to_jsonl_line(raw, False)))

    def test_bad_input_skipped(self):
        for bad in ["not json", "[1,2]", None]:
            self.assertIsNone(ab.to_jsonl_line(bad))

    def test_one_line_per_record(self):
        line = ab.to_jsonl_line('{"payload": {"note": "a\\nb"}}')
        self.assertNotIn("\n", line)

    def test_shard_stable_and_in_range(self):
        self.assertEqual(ab.shard_of("abc", 16), ab.shard_of("abc", 16))
        self.assertTrue(all(0 <= ab.shard_of(str(i), 16) < 16 for i in range(1000)))
        counts = [0] * 16
        for i in range(16000):
            counts[ab.shard_of(f"event-{i}", 16)] += 1
        self.assertGreater(min(counts), 700)  # phân phối đủ đều

    def test_rewrite_same_batch_is_idempotent(self):
        fs = FakeFS()
        w = ab.AdlsBatchWriter(fs)
        p1 = w.write(['{"a":1}', '{"a":2}'], TS, 0, 5)
        p2 = w.write(['{"a":1}', '{"a":2}'], TS, 0, 5)  # restore + ghi lại
        self.assertEqual(p1, p2)
        self.assertEqual(len(fs.store), 1)
        self.assertEqual(fs.store[p1], b'{"a":1}\n{"a":2}\n')


if __name__ == "__main__":
    unittest.main()
