import importlib
import os
import sys
import types
import unittest

ROOT = os.path.join(os.path.dirname(__file__), "..", "..")
ORCH = os.path.join(ROOT, "src", "orchestration")
sys.path.insert(0, os.path.join(ROOT, "tests", "dags"))
import _stubs  # noqa: E402,F401  (cài stub airflow/loguru; thêm src/orchestration vào sys.path)

import jinja2  # noqa: E402


def _install_ray_stub():
    ray = types.ModuleType("ray")
    tune = types.SimpleNamespace(
        randint=lambda *a: ("randint", a), loguniform=lambda *a: ("loguniform", a),
        choice=lambda *a: ("choice", a), uniform=lambda *a: ("uniform", a),
    )
    ray.tune = tune
    sys.modules["ray"] = ray
    sys.modules["pendulum"] = types.SimpleNamespace(datetime=lambda *a, **k: ("dt", a))


def install_modules(testcase, mods):
    saved = {k: sys.modules.get(k) for k in mods}
    sys.modules.update(mods)

    def restore():
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v

    testcase.addCleanup(restore)


def load_tune_config(env=None):
    _install_ray_stub()
    old = dict(os.environ)
    os.environ.update(env or {})
    sys.modules.pop("include.config.tune_config", None)
    try:
        return importlib.import_module("include.config.tune_config")
    finally:
        os.environ.clear()
        os.environ.update(old)


class Sql(unittest.TestCase):
    def render(self, **kw):
        sql = open(os.path.join(ORCH, "include", "sql", "queries", "load_training_data.sql")).read()
        return jinja2.Template(sql).render(feature_columns=["a", "b"], label_column="y", label_minutes=30, **kw)

    def test_reads_the_shared_feature_view(self):
        out = self.render(row_limit=0)
        self.assertIn("a, b,\n    y\n", out)
        self.assertIn("FROM feature_store.session_features", out)
        self.assertNotIn("LIMIT", out)

    def test_label_looks_forward_and_unknown_outcomes_are_dropped(self):
        out = self.render(row_limit=0)
        self.assertIn("RANGE BETWEEN INTERVAL '1 second' FOLLOWING AND INTERVAL '30 minutes' FOLLOWING", out)
        self.assertIn("event_timestamp <= last_event - INTERVAL '30 minutes'", out)

    def test_limit_samples_whole_sessions(self):
        out = self.render(row_limit="7")  # chỉ số nguyên đi qua | int
        self.assertIn("ORDER BY md5(user_session)\nLIMIT 7", out)


class ModelData(unittest.TestCase):
    RULES = {"min_auc": 0.6, "min_valid_positives": 50}

    def setUp(self):
        from include.common import model_data
        self.md = model_data

    def decide(self, auc=0.7, aucpr=0.2, champion=None, positives=100):
        return self.md.promotion_decision({"auc": auc, "aucpr": aucpr}, champion, positives, self.RULES)[0]

    def test_promotion_requires_beating_the_current_model(self):
        self.assertTrue(self.decide())
        self.assertTrue(self.decide(champion={"auc": 0.9, "aucpr": 0.19}))
        self.assertFalse(self.decide(champion={"auc": 0.1, "aucpr": 0.2}))      # bằng nhau: giữ model cũ
        self.assertFalse(self.decide(champion={"auc": 0.1, "aucpr": 0.3}))

    def test_promotion_thresholds(self):
        self.assertFalse(self.decide(auc=0.59))
        self.assertFalse(self.decide(auc=float("nan")))
        self.assertFalse(self.decide(positives=49))
        self.assertFalse(self.decide(aucpr=float("nan"), champion={"auc": 0.5, "aucpr": 0.1}))

    def test_time_split_leaves_a_gap(self):
        import datetime as dt
        import pandas as pd
        df = pd.DataFrame({"event_timestamp": pd.date_range("2019-10-01", periods=101, freq="min")})
        train, valid = self.md.time_split(df, 0.2, dt.timedelta(minutes=30))
        self.assertEqual((len(train), len(valid)), (50, 21))
        self.assertGreater(valid.event_timestamp.min() - train.event_timestamp.max(), dt.timedelta(minutes=30))

    def test_encoding_matches_serving(self):
        """Lệch giữa hai bên làm model nhận số khác lúc train mà không có lỗi nào."""
        import ast
        import typing
        import pandas as pd
        path = os.path.join(ROOT, "src", "serving", "prediction_service.py")
        with open(path, encoding="utf-8") as f:
            tree = ast.parse(f.read())
        tree.body = [n for n in tree.body
                     if isinstance(n, ast.FunctionDef) and n.name in ("_category_key", "prepare_features")]
        serving = {"pd": pd, "Dict": typing.Dict, "List": typing.List}
        exec(compile(tree, path, "exec"), serving)

        df = pd.DataFrame({"brand": ["b", "a", "lạ"], "event_weekday": [2.0, 3.0, 2.0], "price": [1.5, 2.0, 0.25]})
        mappings = {**self.md.fit_mappings(df[:2], ["brand"]), "event_weekday": {"2": 0}}
        names = ["price", "event_weekday", "brand"]
        ours = self.md.encode(df, names, mappings)
        theirs, _ = serving["prepare_features"](df.to_dict("records"), names, mappings)
        self.assertEqual(ours["brand"].tolist(), [1, 0, -1])
        pd.testing.assert_frame_equal(ours, theirs)

    def test_features_exist_in_the_shared_view(self):
        c = load_tune_config()
        with open(os.path.join(ROOT, "src", "feature_stores", "sql", "session_features.sql"), encoding="utf-8") as f:
            view = f.read()
        for name in c.FEATURE_COLUMNS + c.LEGACY_COLUMNS:
            with self.subTest(name):
                self.assertRegex(view, rf"(?m)(^    |AS ){name},?$")
        self.assertNotIn("is_purchased", c.FEATURE_COLUMNS)


class TuneConfig(unittest.TestCase):
    def test_mounted_config_wins_over_stale_env(self):
        """Pod Ray giữ biến môi trường từ lúc khởi động; ConfigMap mới chỉ thấy được qua file."""
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            data = os.path.join(d, "..data")   # đúng cấu trúc symlink của Kubernetes
            os.mkdir(data)
            with open(os.path.join(data, "TRAIN_NUM_BOOST_ROUND"), "w") as f:
                f.write("100\n")
            os.symlink(os.path.join("..data", "TRAIN_NUM_BOOST_ROUND"), os.path.join(d, "TRAIN_NUM_BOOST_ROUND"))
            c = load_tune_config({"RAY_CONFIG_DIR": d, "TRAIN_NUM_BOOST_ROUND": "5", "TUNE_NUM_TRIALS": "3"})
        self.assertEqual(c.TRAINING_CONFIG["num_boost_round"], 100)
        self.assertEqual(c.TUNE_CONFIG["num_trials"], 3)   # không có file thì dùng biến môi trường

    def test_missing_config_directory_keeps_env(self):
        c = load_tune_config({"RAY_CONFIG_DIR": "/khong/co", "TRAIN_NUM_BOOST_ROUND": "5"})
        self.assertEqual(c.TRAINING_CONFIG["num_boost_round"], 5)

    def test_pip_enabled_by_default_and_disabled_by_env(self):
        self.assertIn("pip", load_tune_config().RAY_TASK_CONFIG["runtime_env"])
        env = load_tune_config({"RAY_RUNTIME_PIP": "false"}).RAY_TASK_CONFIG["runtime_env"]
        self.assertNotIn("pip", env)
        self.assertEqual(set(env), {"working_dir", "py_modules"})

    def test_env_overrides_training_params(self):
        c = load_tune_config({"TRAIN_NUM_WORKERS": "1", "TRAIN_CPUS_PER_WORKER": "1", "TUNE_NUM_TRIALS": "2"})
        self.assertEqual(c.TRAINING_CONFIG["num_workers"], 1)
        self.assertEqual(c.TRAINING_CONFIG["resources_per_worker"], {"CPU": 1})
        self.assertEqual(c.TUNE_CONFIG["num_trials"], 2)

    def test_filesystem_backend_selection(self):
        calls = {}
        pafs = types.ModuleType("pyarrow.fs")
        pafs.S3FileSystem = lambda **kw: ("s3", kw)
        pafs.PyFileSystem = lambda h: ("py", h)
        pafs.FSSpecHandler = lambda fs: ("handler", fs)
        pa = types.ModuleType("pyarrow")
        pa.fs = pafs
        adlfs = types.ModuleType("adlfs")
        adlfs.AzureBlobFileSystem = lambda **kw: calls.setdefault("adlfs", kw) and ("adlfs", kw)
        install_modules(self, {"pyarrow": pa, "pyarrow.fs": pafs, "adlfs": adlfs, "azure": types.ModuleType("azure"),
                               "azure.identity": types.ModuleType("azure.identity")})
        c = load_tune_config()
        self.assertEqual(c.get_filesystem()[0], "s3")  # mặc định: MinIO
        os.environ.update({"STORAGE_BACKEND": "adls", "ADLS_ACCOUNT": "stacc"})
        try:
            fs = c.get_filesystem()
        finally:
            os.environ.pop("STORAGE_BACKEND"); os.environ.pop("ADLS_ACCOUNT")
        self.assertEqual(fs[0], "py")
        self.assertEqual(calls["adlfs"], {"account_name": "stacc", "anon": False})
        os.environ["STORAGE_BACKEND"] = "adls"
        os.environ.pop("ADLS_ACCOUNT", None)
        try:
            with self.assertRaises(KeyError):  # thiếu tên storage phải báo rõ, không âm thầm dùng MinIO
                c.get_filesystem()
        finally:
            os.environ.pop("STORAGE_BACKEND")


import pickle  # noqa: E402
import threading  # noqa: E402


def _make(cls, kw):
    return cls(**kw)


class FsspecLike:
    """Mô phỏng fsspec: pickle bằng chính tham số khởi tạo (AbstractFileSystem.__reduce__)."""

    def __init__(self, **kw):
        self.kw = kw

    def __reduce__(self):
        return (_make, (type(self), self.kw))


class Credential:  # đại diện credential async: giữ khoá/context bên trong nên không pickle được
    def __init__(self):
        self.lock = threading.Lock()


class Wrapped:  # thay pafs.PyFileSystem(FSSpecHandler(fs))
    def __init__(self, fs):
        self.fs = fs


class PickleRegression(unittest.TestCase):
    def test_get_filesystem_result_is_picklable(self):
        pafs = types.ModuleType("pyarrow.fs")
        pafs.PyFileSystem = lambda handler: Wrapped(handler)
        pafs.FSSpecHandler = lambda fs: fs
        adlfs = types.ModuleType("adlfs")
        adlfs.AzureBlobFileSystem = FsspecLike
        pa = types.ModuleType("pyarrow")
        pa.fs = pafs
        install_modules(self, {"pyarrow": pa, "pyarrow.fs": pafs, "adlfs": adlfs})
        c = load_tune_config()
        os.environ.update({"STORAGE_BACKEND": "adls", "ADLS_ACCOUNT": "stacc"})
        try:
            fs = c.get_filesystem()
        finally:
            os.environ.pop("STORAGE_BACKEND"); os.environ.pop("ADLS_ACCOUNT")
        restored = pickle.loads(pickle.dumps(fs))          # Ray gửi sang actor bằng cách này
        self.assertEqual(restored.fs.kw, {"account_name": "stacc", "anon": False})

    def test_test_would_catch_the_old_bug(self):
        """Truyền đối tượng credential (như bản trước) làm pickle lỗi: chứng minh test nhạy với lỗi."""
        with self.assertRaises(TypeError):
            pickle.dumps(Wrapped(FsspecLike(account_name="x", credential=Credential())))


class Capacity(unittest.TestCase):
    """Train lồng trong Tune: thiếu CPU thì trial treo vô hạn (lỗi 39 phút ở "1.0/2 CPUs")."""

    STUDENT = {"TRAIN_NUM_WORKERS": "1", "TRAIN_CPUS_PER_WORKER": "1"}

    def test_demand_formula(self):
        c = load_tune_config(self.STUDENT)
        self.assertEqual(c.cpu_demand(), 1.001)                       # trial 0 + trainer 0 + 1 worker x 1
        # cấu hình cũ: trial giữ 1 CPU, trainer 1 CPU, 1 worker => 3 CPU > 2 CPU của cluster => treo
        old = load_tune_config(dict(self.STUDENT, TUNE_TRIAL_CPUS="1", TRAIN_TRAINER_CPUS="1"))
        self.assertEqual(old.cpu_demand(), 3)
        self.assertEqual(old.cpu_demand(include_trial=False), 2)

    def test_default_cluster_config_demand_is_documented(self):
        c = load_tune_config()          # mặc định: 3 worker x 2 CPU
        self.assertEqual(c.cpu_demand(), 6.001)

    def test_guard_fails_fast_instead_of_hanging(self):
        c = load_tune_config(dict(self.STUDENT, TUNE_TRIAL_CPUS="1", TRAIN_TRAINER_CPUS="1"))
        sys.modules["ray"].cluster_resources = lambda: {"CPU": 2.0}
        with self.assertRaises(RuntimeError) as e:
            c.check_cluster_capacity()
        self.assertIn("cần 3 CPU", str(e.exception))
        self.assertIn("chỉ có 2 CPU", str(e.exception))

    def test_guard_passes_with_fixed_defaults(self):
        c = load_tune_config(self.STUDENT)
        sys.modules["ray"].cluster_resources = lambda: {"CPU": 2.0}
        c.check_cluster_capacity()                  # không ném lỗi
        c.check_cluster_capacity(include_trial=False)

    def test_azure_sdk_logging_is_quieted(self):
        import logging
        pafs = types.ModuleType("pyarrow.fs")
        pafs.PyFileSystem = lambda h: h
        pafs.FSSpecHandler = lambda fs: fs
        adlfs = types.ModuleType("adlfs")
        adlfs.AzureBlobFileSystem = FsspecLike
        install_modules(self, {"pyarrow": types.SimpleNamespace(fs=pafs), "pyarrow.fs": pafs, "adlfs": adlfs})
        c = load_tune_config()
        logging.getLogger("azure").setLevel(logging.INFO)
        os.environ.update({"STORAGE_BACKEND": "adls", "ADLS_ACCOUNT": "x"})
        try:
            c.get_filesystem()
        finally:
            os.environ.pop("STORAGE_BACKEND"); os.environ.pop("ADLS_ACCOUNT")
        self.assertEqual(logging.getLogger("azure").level, logging.WARNING)


class Sources(unittest.TestCase):
    def test_no_hardcoded_minio_in_training_dags(self):
        d = os.path.join(ORCH, "dags", "training_pipeline")
        for f in ("hyperparameter_tuning.py", "model_trainer.py"):
            s = open(os.path.join(d, f)).read()
            self.assertNotIn("S3FileSystem(**MINIO_CONFIG)", s, f)
            self.assertIn("get_filesystem()", s, f)

    def test_training_dags_release_cpu_for_nested_train(self):
        d = os.path.join(ORCH, "dags", "training_pipeline")
        tune_src = open(os.path.join(d, "hyperparameter_tuning.py")).read()
        train_src = open(os.path.join(d, "model_trainer.py")).read()
        self.assertIn("tune.with_resources(train_xgboost", tune_src)
        self.assertIn("max_concurrent_trials=", tune_src)
        for name, src in (("hyperparameter_tuning", tune_src), ("model_trainer", train_src)):
            self.assertIn("trainer_resources=", src, name)
            self.assertIn("check_cluster_capacity(", src, name)

    def test_model_trainer_has_no_deprecated_stage_api(self):
        s = open(os.path.join(ORCH, "dags", "training_pipeline", "model_trainer.py")).read()
        self.assertNotIn("transition_model_version_stage(", s)
        self.assertNotIn("create_model_version(", s)


class DataLoader(unittest.TestCase):
    def load(self, purchases):
        import pandas as pd
        n = 200
        frame = pd.DataFrame({"event_timestamp": pd.date_range("2019-10-01", periods=n, freq="min"),
                              "brand": ["cũ"] * 150 + ["mới"] * 50, "price": 1.23456789,
                              "category_code_level1": "x", "category_code_level2": "y", "event_weekday": 2,
                              "activity_count": 1, "will_purchase": [int(i in purchases) for i in range(n)]})
        for c in ("session_events", "session_products", "session_carts", "session_seconds", "product_events",
                  "product_in_cart"):
            frame[c] = 1

        class Hook:
            queries = []

            def __init__(self, **kw):
                pass

            def get_pandas_df(self, q):
                Hook.queries.append(q)
                return frame

        sys.modules["airflow.providers.postgres.hooks.postgres"].PostgresHook = Hook
        sys.modules["include.common.scripts.sql_utils"].load_sql_template = (
            lambda f: open(os.path.join(ORCH, "include", "sql", f)).read())
        _install_ray_stub()
        sys.modules.pop("include.config.tune_config", None)
        sys.modules.pop("training_pipeline.data_loader", None)
        dl = importlib.import_module("training_pipeline.data_loader")
        return dl.load_training_data(), Hook.queries[-1]

    def test_split_encoding_and_limit(self):
        import json
        _stubs.Variable.store = {"TRAINING_ROW_LIMIT": "1234"}
        self.addCleanup(setattr, _stubs.Variable, "store", {})
        out, query = self.load({5, 190})
        self.assertIn("LIMIT 1234", query)
        json.dumps(out)                                            # đi qua XCom
        self.assertEqual(out["category_mappings"]["brand"], {"cũ": 0})   # không học từ validation
        self.assertEqual(set(out["train"]["brand"]), {0})
        self.assertEqual(set(out["valid"]["brand"]), {"mới"})      # giá trị gốc để mỗi model tự mã hóa
        self.assertNotIn("activity_count", out["train"])
        self.assertIn("activity_count", out["valid"])
        self.assertEqual(sum(out["valid"]["will_purchase"]), 1)

    def test_no_positive_in_validation_is_an_error(self):
        with self.assertRaises(sys.modules["airflow.exceptions"].AirflowException) as e:
            self.load({5})
        self.assertIn("không đủ dữ liệu", str(e.exception))

if __name__ == "__main__":
    unittest.main()
