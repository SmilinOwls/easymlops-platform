import os
import sys
import tempfile
import types
import unittest

FS = os.path.join(os.path.dirname(__file__), "..", "..", "src", "feature_stores")
sys.path.insert(0, FS)
# loguru không có trong môi trường test tối giản
if "loguru" not in sys.modules:
    sys.modules["loguru"] = types.SimpleNamespace(
        logger=types.SimpleNamespace(info=lambda *a, **k: None, error=lambda *a, **k: None)
    )

import render_config as rc  # noqa: E402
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

    def test_columns_consistent(self):
        self.assertEqual(len(ft.FEATURE_NAMES), len(ft.FEATURE_TYPES))
        self.assertEqual(len(ft.ENTITY_NAMES), len(ft.ENTITY_TYPES))

    def test_ensure_calls_writer(self):
        w = self.W()
        ft.ensure_feature_tables(w)
        self.assertEqual(w.calls[0]["table_name"], "streaming_features")

    def test_writer_returning_false_is_error(self):
        with self.assertRaises(RuntimeError):
            ft.ensure_feature_tables(self.W(result=False))


if __name__ == "__main__":
    unittest.main()
