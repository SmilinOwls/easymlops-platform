import os
import sys
import tempfile
import types
import unittest
from unittest import mock

import pandas as pd

FS = os.path.join(os.path.dirname(__file__), "..", "..", "src", "feature_stores")
sys.path.insert(0, FS)
# loguru không có trong môi trường test tối giản
if "loguru" not in sys.modules:
    sys.modules["loguru"] = types.SimpleNamespace(
        logger=types.SimpleNamespace(info=lambda *a, **k: None, error=lambda *a, **k: None)
    )

import render_config as rc  # noqa: E402
import feature_batch as fb  # noqa: E402
import feature_tables as ft  # noqa: E402

TEMPLATE = open(os.path.join(FS, "feature_store.template.yaml")).read()
ENV = {
    "PG_FEAST_PASSWORD": "pw1",
    "PG_HOST": "db.example.com",
    "REDIS_HOST": "redis",
    "REDIS_PASSWORD": "rpw",
}


class Render(unittest.TestCase):
    def test_required_vars_of_template(self):
        self.assertEqual(rc.required_vars(TEMPLATE), set(ENV))

    def test_render_substitutes_all(self):
        out = rc.render(TEMPLATE, ENV)
        self.assertNotIn("$", out)
        self.assertIn("postgresql+psycopg://feast:pw1@db.example.com:5432/feast_registry", out)
        self.assertIn("redis:6379,password=rpw", out)

    def test_missing_or_empty_var_is_reported(self):
        env = dict(ENV, REDIS_PASSWORD="")
        env.pop("PG_HOST")
        with self.assertRaises(KeyError) as e:
            rc.render(TEMPLATE, env)
        self.assertEqual(e.exception.args[0], "PG_HOST, REDIS_PASSWORD")

    def test_dollar_escape(self):
        self.assertEqual(rc.render("a: $$HOME ${X}", {"X": "1"}), "a: $HOME 1")

    def test_cli_writes_private_file_and_exit_codes(self):
        with tempfile.TemporaryDirectory() as d:
            t, o = os.path.join(d, "t.yaml"), os.path.join(d, "o.yaml")
            open(t, "w").write(TEMPLATE)
            old = dict(os.environ)
            os.environ.update(ENV)
            try:
                self.assertEqual(rc.main(["--template", t, "--out", o]), 0)
                self.assertEqual(oct(os.stat(o).st_mode & 0o777), "0o600")
                os.environ.pop("PG_HOST")
                self.assertEqual(rc.main(["--template", t, "--out", o]), 2)
            finally:
                os.environ.clear()
                os.environ.update(old)

    def test_template_is_valid_yaml_after_render(self):
        import yaml
        cfg = yaml.safe_load(rc.render(TEMPLATE, ENV))
        self.assertEqual(cfg["registry"]["registry_type"], "sql")
        self.assertEqual(cfg["offline_store"]["sslmode"], "require")


class Tables(unittest.TestCase):
    class W:
        def __init__(self, result=True):
            self.calls, self.result = [], result

        def create_table_from_features(self, **kw):
            self.calls.append(kw)
            return self.result

    def setUp(self):
        # sqlalchemy không có trong môi trường test tối giản
        self.statements = []
        patcher = mock.patch.dict(sys.modules, {"sqlalchemy": types.SimpleNamespace(text=str)})
        patcher.start()
        self.addCleanup(patcher.stop)

    def writer(self, result=True):
        w = self.W(result)
        w.db_schema, w.engine = "fs", self.engine()
        return w

    def engine(self, *answers):
        conn = mock.MagicMock()
        conn.execute.side_effect = lambda s: (
            self.statements.append(s), mock.Mock(scalar=lambda: answers[len(self.statements) - 1] if answers else None)
        )[1]
        conn.exec_driver_sql.side_effect = self.statements.append
        engine = mock.MagicMock()
        engine.begin.return_value.__enter__.return_value = conn
        engine.connect.return_value.__enter__.return_value = conn
        return engine

    def test_columns_consistent(self):
        self.assertEqual(len(ft.FEATURE_NAMES), len(ft.FEATURE_TYPES))
        self.assertEqual(len(ft.ENTITY_NAMES), len(ft.ENTITY_TYPES))

    def test_ensure_calls_writer(self):
        w = self.writer()
        ft.ensure_feature_tables(w)
        self.assertEqual(w.calls[0]["table_name"], "streaming_features")

    def test_writer_returning_false_is_error(self):
        with self.assertRaises(RuntimeError):
            ft.ensure_feature_tables(self.writer(result=False))
        self.assertEqual(self.statements, [])

    def test_source_columns_make_writes_idempotent(self):
        ft.ensure_feature_tables(self.writer())
        lock, alter, index, session_index, view = self.statements
        self.assertIn("pg_advisory_xact_lock", lock)
        self.assertEqual(alter.count("ADD COLUMN IF NOT EXISTS"), 4)
        self.assertIn("(user_session)", session_index)
        self.assertTrue(view.startswith("CREATE OR REPLACE VIEW fs.session_features AS"))
        self.assertIn("FROM fs.streaming_features", view)
        self.assertNotIn("{schema}", view)
        self.assertIn("CREATE UNIQUE INDEX IF NOT EXISTS", index)
        self.assertIn("(kafka_partition, kafka_offset, kafka_timestamp_ms)", index)

    def test_starting_position(self):
        self.assertEqual(ft.starting_position(self.engine(123), "fs")["startingTimestamp"], "123")
        self.statements.clear()
        self.assertEqual(ft.starting_position(self.engine(None, False), "fs"), {"startingOffsets": "earliest"})
        self.statements.clear()
        self.assertEqual(ft.starting_position(self.engine(None, True), "fs"), {"startingOffsets": "latest"})


class OfflineWrite(unittest.TestCase):
    def test_write_failure_is_raised(self):
        sa = types.ModuleType("sqlalchemy")
        sa.create_engine, sa.text = mock.MagicMock(), str
        orm = types.SimpleNamespace(sessionmaker=mock.MagicMock())
        pg = types.SimpleNamespace(insert=mock.MagicMock())
        mods = {"sqlalchemy": sa, "sqlalchemy.orm": orm, "sqlalchemy.dialects": types.ModuleType("d"),
                "sqlalchemy.dialects.postgresql": pg}
        with mock.patch.dict(sys.modules, mods):
            sys.modules.pop("offline_write_batch", None)
            import offline_write_batch as ow
            self.addCleanup(sys.modules.pop, "offline_write_batch", None)
            df = mock.MagicMock()
            df.to_sql.side_effect = ConnectionError("PostgreSQL down")
            with self.assertRaises(ConnectionError):
                ow.PostgreSQLOfflineWriter(host="h", port=1).write_batch(df, "t")

    def test_ingest_uses_its_own_batch_writer(self):
        with open(os.path.join(FS, "ingest_stream.py")) as f:
            source = f.read()
        body = source.split("def process_batch", 1)[1].split("\nclass ", 1)[0]
        self.assertTrue(body.rstrip().endswith("raise"))
        # batch_write của Feast bỏ bớt sự kiện trước khi ghi offline
        self.assertIn("def _write_stream_data", source)
        self.assertIn(".foreachBatch(process_batch)", source)


class FeatureBatch(unittest.TestCase):
    def frame(self, *rows):
        cols = ["user_id", "product_id", "user_session", "event_timestamp", "session_events", "kafka_timestamp_ms",
                "kafka_offset"]
        return pd.DataFrame(rows, columns=cols)

    def write(self, events, view=None, online_error=None):
        calls = []

        def read(sessions):
            calls.append(("read", sessions))
            return view

        def online(rows):
            calls.append(("online", rows))
            if online_error:
                raise online_error

        fb.write_features(events, lambda rows: calls.append(("offline", rows)), read, online)
        return calls

    def test_online_gets_latest_view_row_of_touched_pairs(self):
        events = self.frame((1, 1, "s", "00:02", 0, 12, 7), (1, 1, "s", "00:01", 0, 11, 6))
        view = self.frame((1, 1, "s", "00:01", 2, 11, 6), (1, 1, "s", "00:02", 3, 12, 7), (1, 9, "s", "00:00", 1, 10, 5))
        calls = self.write(events, view)
        self.assertEqual([c[0] for c in calls], ["offline", "read", "online"])
        self.assertEqual(len(calls[0][1]), 2)
        self.assertEqual(calls[1][1], ["s"])
        online = calls[2][1]
        # sản phẩm 9 không có sự kiện mới nên không ghi lại
        self.assertEqual(online[["product_id", "session_events"]].values.tolist(), [[1, 3]])

    def test_same_second_uses_kafka_order(self):
        latest = fb.latest_per_entity(self.frame((1, 1, "s", "00:00", 2, 10, 6), (1, 1, "s", "00:00", 1, 10, 5)))
        self.assertEqual(latest["session_events"].tolist(), [2])

    def test_empty_batch_writes_nothing(self):
        self.assertEqual(self.write(self.frame()), [])

    def test_replay_of_rows_hidden_by_the_view_skips_online(self):
        events = self.frame((1, 1, "s", "00:00", 0, 1, 1))
        calls = self.write(events, view=self.frame().astype({"user_id": "int64", "product_id": "int64"}))
        self.assertEqual([c[0] for c in calls], ["offline", "read"])

    def test_online_error_is_raised_after_offline_write(self):
        row = self.frame((1, 1, "s", "00:00", 1, 1, 1))
        with self.assertRaises(ConnectionError):
            self.write(row, row, online_error=ConnectionError())


class SharedDefinition(unittest.TestCase):
    def read(self, *path):
        with open(os.path.join(FS, *path), encoding="utf-8") as f:
            return f.read()

    def test_every_feature_comes_from_the_view(self):
        import re
        view = self.read("sql", "session_features.sql")
        fields = re.findall(r'Field\(name="(\w+)"', self.read("features_view.py"))
        self.assertIn("product_in_cart", fields)
        for name in fields:
            with self.subTest(name):
                self.assertRegex(view, rf"(?m)(^    |AS ){name},?$")
        self.assertIn("feature_store.session_features", self.read("sql", "validated_events.sql"))

    def test_api_does_not_hardcode_features(self):
        self.assertIn("for f in view.features", self.read("api.py"))


if __name__ == "__main__":
    unittest.main()
