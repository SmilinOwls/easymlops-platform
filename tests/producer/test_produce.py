import os
import runpy
import sys
import types
import unittest

import pandas as pd

PRODUCE = os.path.join(os.path.dirname(__file__), "..", "..", "src", "producer", "produce.py")


class FakeProducer:
    sent = []

    def __init__(self, **kw):
        pass

    def send(self, topic, value=None):
        FakeProducer.sent.append((topic, value))

    def flush(self):
        pass


class FakeAdmin:
    deleted = []
    created = []

    def __init__(self, **kw):
        pass

    def create_topics(self, topics):
        FakeAdmin.created.append(topics)
        raise RuntimeError("TopicAlreadyExists")  # giống Strimzi: topic đã có

    def delete_topics(self, names):
        FakeAdmin.deleted.append(names)


def df(n):
    return pd.DataFrame({
        "event_time": [f"2019-10-01 00:00:{i % 60:02d} UTC" for i in range(n)],
        "event_type": ["view"] * n, "product_id": range(1, n + 1), "category_id": [7] * n,
        "category_code": [None if i % 2 else "a.b" for i in range(n)],
        "brand": ["x"] * n, "price": [10.5] * n, "user_id": range(100, 100 + n), "user_session": ["s"] * n,
    })


import json as _json
import tempfile as _tmp

_SCHEMA_DIR = _tmp.mkdtemp()
with open(os.path.join(_SCHEMA_DIR, "ecommerce_events.avsc"), "w") as _f:  # schema tối giản thay cho file trong repo
    _json.dump({"fields": [{"name": "event_time", "type": "string"}, {"name": "price", "type": "double"}]}, _f)


def run(env, n=50, argv=None):
    argv = argv or ("produce.py", "--mode", "setup", "-b", "k:9092", "-c", _SCHEMA_DIR)
    FakeProducer.sent, FakeAdmin.deleted, FakeAdmin.created = [], [], []
    kafka = types.ModuleType("kafka")
    kafka.KafkaProducer, kafka.KafkaAdminClient = FakeProducer, FakeAdmin
    admin = types.ModuleType("kafka.admin")
    admin.NewTopic = lambda **kw: kw
    dotenv = types.ModuleType("dotenv")
    dotenv.load_dotenv = lambda *a, **k: None
    # nếu code còn import schema_registry ở mức module thì test sẽ lỗi ImportError (đúng mục đích)
    mods = {"kafka": kafka, "kafka.admin": admin, "dotenv": dotenv}
    saved_mods = {k: sys.modules.get(k) for k in mods}
    saved_env, saved_argv, saved_read = dict(os.environ), sys.argv, pd.read_parquet
    sys.modules.update(mods)
    sys.modules.pop("schema_registry", None)
    os.environ.update(env)
    sys.argv = list(argv)
    pd.read_parquet = lambda path, *a, **k: df(n)
    try:
        runpy.run_path(PRODUCE, run_name="__main__")
    finally:
        pd.read_parquet = saved_read
        sys.argv = saved_argv
        os.environ.clear(); os.environ.update(saved_env)
        for k, v in saved_mods.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v
    return list(FakeProducer.sent)


BASE = {"SCHEMA_REGISTRY_ENABLED": "false", "PRODUCER_TEARDOWN": "false",
        "PRODUCER_SEND_INTERVAL_SECONDS": "0", "PRODUCER_INVALID_RATIO": "0",
        "KAFKA_OUTPUT_TOPICS": "tracking.raw_user_behavior"}


class Producer(unittest.TestCase):
    def test_runs_without_schema_registry_and_keeps_topic(self):
        import json
        sent = run(BASE)
        self.assertEqual(len(sent), 50)
        self.assertEqual(FakeAdmin.deleted, [])                      # không xoá topic
        topic, value = sent[0]
        self.assertEqual(topic, "tracking.raw_user_behavior")
        msg = json.loads(value)
        self.assertEqual(set(msg), {"schema", "payload"})            # envelope Flink cần
        self.assertTrue(msg["schema"]["fields"])
        self.assertEqual(msg["payload"]["product_id"], 1)
        self.assertIsNone(json.loads(sent[1][1])["payload"]["category_code"])

    def test_max_records_caps_output(self):
        self.assertEqual(len(run(dict(BASE, PRODUCER_MAX_RECORDS="7"))), 7)

    def test_invalid_ratio_one_makes_all_prices_negative(self):
        import json
        sent = run(dict(BASE, PRODUCER_INVALID_RATIO="1"), n=10)
        self.assertTrue(all(json.loads(v)["payload"]["price"] == -100 for _, v in sent))
        sent = run(BASE, n=10)
        self.assertTrue(all(json.loads(v)["payload"]["price"] == 10.5 for _, v in sent))

    def test_teardown_default_keeps_old_behaviour(self):
        env = dict(BASE)
        env.pop("PRODUCER_TEARDOWN")
        run(env, n=3)
        self.assertEqual(FakeAdmin.deleted, [["tracking.raw_user_behavior"]])

    def test_records_are_generated_lazily(self):
        src = open(PRODUCE).read()
        self.assertNotIn(".tolist()", src)


if __name__ == "__main__":
    unittest.main()
