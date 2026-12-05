import json
import unittest
from datetime import datetime, timezone

from _stubs import AirflowSkipException, Variable  # noqa: F401 (cài stub trước khi import code)

from include.common import ingest_logic as il
from include.common.scripts import db_utils
from include.common.scripts.fact_schemas import FactEventSchema
from include.config.data_pipeline_config import DataPipelineConfig
import data_pipeline.bronze.ingest_raw_data as ingest
from data_pipeline.silver import transform_data as silver
from data_pipeline.gold import load_to_dwh as gold


class MemStore:
    def __init__(self, files=None):
        self.files = dict(files or {})

    def check(self): pass
    def list_keys(self, prefix): return {k for k in self.files if k.startswith(prefix)}
    def read_bytes(self, key):
        v = self.files[key]
        if isinstance(v, Exception):
            raise v
        return v.encode()
    def read_text(self, key): return self.files.get(key)
    def write_text(self, key, text): self.files[key] = text


def cfg(**kw):
    d = dict(backend="adls", container_name="validated-events", base_prefix="",
             account_url="https://x.dfs.core.windows.net", s3_conn_id="minio_conn",
             schema_registry_url="", schema_subject="", batch_size=2, max_records=1000)
    d.update(kw)
    return DataPipelineConfig(**d)


TS = datetime(2026, 12, 5, 10, tzinfo=timezone.utc)
PFX = "year=2026/month=12/day=05/hour=10"


def rec(i, **kw):
    p = {"event_time": f"2019-10-01 00:00:{i:02d} UTC", "event_type": "view", "product_id": 100 + i,
         "category_id": 7, "category_code": "electronics.smartphone", "brand": "apple",
         "price": 99.5, "user_id": 1000 + i % 3, "user_session": f"s{i % 2}", "record_hash": f"h{i}"}
    p.update(kw)
    return {"payload": p, "valid": "VALID"}


class IngestLogic(unittest.TestCase):
    def test_parse_formats(self):
        self.assertEqual(il.parse_records('{"a":1}'), [{"a": 1}])
        self.assertEqual(il.parse_records('[{"a":1},{"a":2}]'), [{"a": 1}, {"a": 2}])
        self.assertEqual(il.parse_records('{"a":1}\n\n{"a":2}\n'), [{"a": 1}, {"a": 2}])
        self.assertEqual(il.parse_records("  \n"), [])

    def test_read_files_truncates_and_reports_errors(self):
        store = MemStore({f"f{i}": json.dumps({"i": i}) for i in range(6)})
        store.files["f9"] = ValueError("boom")
        r = il.read_files(store, sorted(store.files), max_records=2, chunk_size=2, max_workers=2)
        self.assertTrue(r["truncated"])
        self.assertEqual(len(r["records"]), 2)
        r = il.read_files(store, sorted(store.files), max_records=100, chunk_size=3)
        self.assertEqual(len(r["errors"]), 1)
        self.assertEqual(len(r["processed_keys"]), 6)


class Config(unittest.TestCase):
    def test_prefix(self):
        self.assertEqual(cfg().prefix_for(TS), PFX)
        self.assertEqual(cfg(base_prefix="topics/t/").prefix_for(TS), "topics/t/" + PFX)

    def test_validation(self):
        with self.assertRaises(ValueError):
            cfg(account_url="")
        with self.assertRaises(ValueError):
            cfg(backend="gcs")

    def test_roundtrip_and_defaults(self):
        c = cfg()
        self.assertEqual(DataPipelineConfig.from_dict(c.to_dict()), c)
        Variable.store = {"DATA_LAKE_BACKEND": "adls", "ADLS_ACCOUNT_URL": "https://a.dfs.core.windows.net"}
        d = DataPipelineConfig.from_airflow_variables()
        self.assertEqual((d.container_name, d.base_prefix), ("validated-events", ""))
        Variable.store = {}
        d = DataPipelineConfig.from_airflow_variables()
        self.assertEqual(d.container_name, "validated-events-bucket")
        self.assertTrue(d.base_prefix.startswith("topics/"))


class CheckpointSemantics(unittest.TestCase):
    """Lỗi cũ: checkpoint ghi ngay khi ingest => downstream fail rồi retry thì mất dữ liệu."""

    def test_ingest_does_not_commit_until_gold_succeeds(self):
        store = MemStore({f"{PFX}/part-0.jsonl": "\n".join(json.dumps(rec(i)) for i in range(3)),
                          f"{PFX}/part-1.jsonl": json.dumps(rec(5))})
        ingest.make_store = lambda c: store
        out = ingest.ingest_raw_data(cfg().to_dict(), True, data_interval_start=TS)
        self.assertEqual(len(out["data"]), 4)
        self.assertNotIn(il.checkpoint_key(PFX), store.files)  # chưa commit
        # retry sau khi downstream lỗi: vẫn đọc lại được
        again = ingest.ingest_raw_data(cfg().to_dict(), True, data_interval_start=TS)
        self.assertEqual(len(again["data"]), 4)
        # commit sau khi load thành công
        ingest.commit_checkpoint(cfg().to_dict(), out, {"success": True})
        with self.assertRaises(AirflowSkipException):
            ingest.ingest_raw_data(cfg().to_dict(), True, data_interval_start=TS)

    def test_skip_when_empty_hour(self):
        ingest.make_store = lambda c: MemStore()
        with self.assertRaises(AirflowSkipException):
            ingest.ingest_raw_data(cfg().to_dict(), True, data_interval_start=TS)


class Silver(unittest.TestCase):
    def test_empty_skips_downstream(self):
        with self.assertRaises(AirflowSkipException):
            silver.transform_data({"data": []})

    def test_transform_and_passthrough(self):
        rows = []
        for i in range(4):
            r = rec(i)["payload"]
            r["processed_date"] = "x"
            rows.append(r)
        rows.append(dict(rows[0]))  # trùng record_hash
        out = silver.transform_data({"data": rows, "processed_keys": ["k"], "prefix": PFX})
        self.assertEqual(len(out["data"]), 4)
        self.assertNotIn("skip", out)
        self.assertEqual((out["processed_keys"], out["prefix"]), (["k"], PFX))
        self.assertTrue({"events_in_session", "price_tier", "category_l1", "event_date"} <= set(out["data"][0]))
        json.dumps(out)  # phải serialize được qua XCom

    def test_helpers(self):
        self.assertEqual([silver.categorize_price(p) for p in (10, 100, 500, 5000)], ["low", "medium", "high", "luxury"])
        self.assertEqual(silver.split_category_code("a.b"), ("a", "b", None))
        self.assertEqual(silver.split_category_code(None), (None, None, None))


class Gold(unittest.TestCase):
    def test_fact_has_hash_and_dedupes(self):
        out = silver.transform_data({"data": [rec(i)["payload"] for i in range(3)]})
        import pandas as pd
        df = pd.DataFrame(out["data"] + out["data"][:1])
        fact = gold.create_fact_events(df)
        self.assertIn("record_hash", fact.columns)
        self.assertEqual(len(fact), 3)

    def test_dim_date_unique_pk(self):
        import pandas as pd
        df = pd.DataFrame({"event_date": ["2019-10-01"] * 3, "event_hour": [0, 1, 2], "day_of_week": ["Tuesday"] * 3})
        self.assertEqual(len(gold.create_dim_date(df)), 1)


class Schemas(unittest.TestCase):
    def test_index_idempotent(self):
        f = db_utils.make_index_idempotent
        self.assertEqual(f("CREATE INDEX i ON t (c)"), "CREATE INDEX IF NOT EXISTS i ON t (c)")
        self.assertEqual(f("CREATE UNIQUE INDEX u ON t (c)"), "CREATE UNIQUE INDEX IF NOT EXISTS u ON t (c)")
        self.assertEqual(f("CREATE INDEX IF NOT EXISTS i ON t (c)"), "CREATE INDEX IF NOT EXISTS i ON t (c)")

    def test_all_ddl_is_schema_qualified(self):
        from include.common.scripts import dim_schemas as d
        for cls in (d.DimUserSchema, d.DimProductSchema, d.DimCategorySchema, d.DimDateSchema, FactEventSchema):
            for sql in cls.indexes + getattr(cls, "migrations", []):
                self.assertIn(" dwh.", sql, sql)
        for col in ("user_id", "product_id", "category_id", "event_date"):
            self.assertIn("REFERENCES dwh.", FactEventSchema.table_schema[col])

    def test_fact_columns_match_loader(self):
        self.assertIn("record_hash", FactEventSchema.table_schema)


if __name__ == "__main__":
    unittest.main()
