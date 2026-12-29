import asyncio
import importlib
import json
import os
import sys
import types
import unittest
from unittest import mock

SERVING = os.path.join(os.path.dirname(__file__), "..", "..", "src", "serving")
sys.path.insert(0, SERVING)


class Cleanup:
    """Cài module giả và khôi phục sau test (tránh làm hỏng test khác)."""

    def __init__(self, tc):
        self.tc, self.saved = tc, {}
        tc.addCleanup(self.restore)

    def install(self, name, mod):
        self.saved.setdefault(name, sys.modules.get(name))
        sys.modules[name] = mod

    def restore(self):
        for k, v in self.saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v


class Settings(unittest.TestCase):
    def test_defaults_target_cluster_services(self):
        import serving_config as sc
        s = sc.load_settings({})
        self.assertEqual(s.feature_retrieval_url, "http://feature-retrieval.feast.svc:8001")
        self.assertEqual(s.mlflow_uri, "http://mlflow.mlflow.svc:5000")
        self.assertEqual(s.model_name, "purchase_prediction_model")

    def test_env_overrides(self):
        import serving_config as sc
        s = sc.load_settings({"FEATURE_RETRIEVAL_URL": "http://x:1", "MODEL_NAME": "m", "MLFLOW_TRACKING_URI": "http://y:2"})
        self.assertEqual((s.feature_retrieval_url, s.model_name, s.mlflow_uri), ("http://x:1", "m", "http://y:2"))


class Telemetry(unittest.TestCase):
    def setUp(self):
        import telemetry
        self.t = importlib.reload(telemetry)
        self.c = Cleanup(self)
        self.old = dict(os.environ)

    def tearDown(self):
        os.environ.clear(); os.environ.update(self.old)

    def test_disabled_without_endpoint_and_imports_nothing(self):
        os.environ.pop("OTEL_EXPORTER_OTLP_ENDPOINT", None)
        sys.modules.pop("opentelemetry", None)
        self.assertFalse(self.t.setup_telemetry("x"))
        self.assertNotIn("opentelemetry", sys.modules)   # không phụ thuộc SDK khi tắt
        os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "   "
        self.assertFalse(self.t.telemetry_enabled())

    def test_enabled_configures_once_with_endpoint_from_env(self):
        names = ["opentelemetry", "opentelemetry.exporter", "opentelemetry.exporter.otlp",
                 "opentelemetry.exporter.otlp.proto", "opentelemetry.exporter.otlp.proto.grpc",
                 "opentelemetry.exporter.otlp.proto.grpc.metric_exporter",
                 "opentelemetry.exporter.otlp.proto.grpc.trace_exporter",
                 "opentelemetry.sdk", "opentelemetry.sdk.metrics", "opentelemetry.sdk.metrics.export",
                 "opentelemetry.sdk.resources", "opentelemetry.sdk.trace", "opentelemetry.sdk.trace.export"]
        mocks = {n: mock.MagicMock() for n in names}
        for n, m in mocks.items():
            self.c.install(n, m)
        os.environ.update({"OTEL_EXPORTER_OTLP_ENDPOINT": "http://col:4317", "OTEL_SERVICE_NAME": "svc-a"})
        self.assertTrue(self.t.setup_telemetry("default"))
        self.assertTrue(self.t.setup_telemetry("default"))           # lần 2: không cấu hình lại
        span_exp = mocks["opentelemetry.exporter.otlp.proto.grpc.trace_exporter"].OTLPSpanExporter
        span_exp.assert_called_once_with(endpoint="http://col:4317", insecure=True)
        mocks["opentelemetry.sdk.trace"].TracerProvider.assert_called_once()
        mocks["opentelemetry.sdk.resources"].Resource.create.assert_called_once_with({"service.name": "svc-a"})


class Sources(unittest.TestCase):
    def read(self, f):
        with open(os.path.join(SERVING, f)) as fh:
            return fh.read()

    def test_main_is_importable_by_rayservice(self):
        s = self.read("main.py")
        self.assertNotIn("ray.init(", s)
        self.assertNotIn("serve.start(", s)
        self.assertIn("entrypoint = APIIngress.bind(", s)
        self.assertIn('@app.get("/healthz")', s)
        self.assertNotIn("otel-collector:4317", s)      # không còn địa chỉ collector cứng

    def test_feature_client_has_timeout_and_status_check(self):
        s = self.read("online_feature_service.py")
        self.assertIn("timeout=self.timeout", s)
        self.assertIn("raise_for_status()", s)

    def test_prediction_uses_plain_dmatrix(self):
        s = self.read("prediction_service.py")
        self.assertIn("xgb.DMatrix(df)", s)
        self.assertNotIn("enable_categorical", s)
        self.assertNotIn("feature_types", s)

    def test_requirements_drop_stale_pins(self):
        r = "\n".join(l for l in self.read("requirements.txt").splitlines() if not l.startswith("#"))
        self.assertNotIn("grpcio", r)
        self.assertNotIn("protobuf", r)
        self.assertIn("mlflow-skinny==2.19.0", r)


# ---------- PredictionService: reload + DMatrix, chạy với phụ thuộc giả ----------
class FakeModel:
    feature_names = None  # model cũ không lưu tên cột

    def __init__(self, version):
        self.version = version

    def predict(self, dm):
        class Out(list):
            def tolist(self_inner):
                return list(self_inner)
        return Out([float(self.version)] * dm.rows)


class Env:
    """Registry MLflow giả: alias current trỏ vào version `current`."""
    current = "1"
    fail_alias = False
    dmatrix_calls = []


def load_prediction_module(tc):
    c = Cleanup(tc)
    import pandas as pd
    Env.current, Env.fail_alias, Env.dmatrix_calls = "1", False, []

    class MV:
        def __init__(self, v):
            self.version, self.run_id = v, f"run{v}"

    class Client:
        def __init__(self, *a, **k):
            pass

        def get_model_version_by_alias(self, name, alias):
            if Env.fail_alias:
                raise RuntimeError("mlflow down")
            return MV(Env.current)

    mlflow = types.ModuleType("mlflow")
    mlflow.set_tracking_uri = lambda uri: None
    mlflow.xgboost = types.SimpleNamespace(load_model=lambda uri: FakeModel(uri.rsplit("/", 1)[1]))
    mlflow.artifacts = types.SimpleNamespace(load_dict=lambda uri: {"brand": {"apple": 0}})
    tracking = types.ModuleType("mlflow.tracking")
    tracking.MlflowClient = Client

    class DM:
        def __init__(self, df, **kw):
            Env.dmatrix_calls.append(kw)
            self.rows, self.cols = len(df), list(df.columns)

    xgb = types.ModuleType("xgboost")
    xgb.DMatrix = DM
    otel_trace = types.SimpleNamespace(get_tracer=lambda n: mock.MagicMock())
    otel = types.ModuleType("opentelemetry")
    otel.trace = otel_trace
    otel_t = types.ModuleType("opentelemetry.trace")
    otel_t.SpanKind = types.SimpleNamespace(SERVER=1)
    serve = types.SimpleNamespace(deployment=lambda *a, **k: (lambda cls: cls))
    ray = types.ModuleType("ray")
    ray.serve = serve
    loguru = types.ModuleType("loguru")
    loguru.logger = mock.MagicMock()
    for n, m in {"mlflow": mlflow, "mlflow.tracking": tracking, "xgboost": xgb, "opentelemetry": otel,
                 "opentelemetry.trace": otel_t, "ray": ray, "ray.serve": serve, "loguru": loguru,
                 "telemetry": types.SimpleNamespace(setup_telemetry=lambda *a, **k: False)}.items():
        c.install(n, m)
    c.install("prediction_service", None)
    sys.modules.pop("prediction_service", None)
    return importlib.import_module("prediction_service"), pd


class Prediction(unittest.TestCase):
    def setUp(self):
        # Python 3.9: asyncio.Lock() có thể yêu cầu current event loop.
        self._old_loop = None
        try:
            self._old_loop = asyncio.get_event_loop()
        except RuntimeError:
            pass

        self._test_loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._test_loop)

        self.addCleanup(self._restore_event_loop)

    def _restore_event_loop(self):
        asyncio.set_event_loop(self._old_loop)

        if not self._test_loop.is_closed():
            self._test_loop.close()

    def make(self):
        ps, pd = load_prediction_module(self)
        os.environ["MODEL_RELOAD_INTERVAL_SECONDS"] = "0"

        self.addCleanup(
            lambda: os.environ.pop("MODEL_RELOAD_INTERVAL_SECONDS", None)
        )

        return ps.PredictionService("m", "http://mlflow"), pd

    def test_loads_version_behind_alias(self):
        svc, _ = self.make()
        self.assertEqual(svc.model_version, "1")

    def test_reloads_when_alias_moves(self):
        svc, _ = self.make()
        Env.current = "2"

        svc._maybe_reload()

        self.assertEqual(svc.model_version, "2")
        self.assertEqual(svc.model.version, "2")

    def test_reload_failure_keeps_serving_old_model(self):
        svc, _ = self.make()
        Env.fail_alias = True

        svc._maybe_reload()

        self.assertEqual(svc.model_version, "1")

    def test_predict_returns_version_and_uses_plain_dmatrix(self):
        svc, _ = self.make()

        feats = [{
            "brand": "apple",
            "price": 10.5,
            "event_weekday": 2,
            "category_code_level1": "x",
            "category_code_level2": "y",
            "activity_count": 3
        }]

        out = asyncio.run(svc(feats))

        self.assertTrue(out["success"], out)
        self.assertEqual(out["model_version"], "1")
        self.assertEqual(out["predictions"], [1.0])
        self.assertEqual(Env.dmatrix_calls[-1], {})
        self.assertEqual(out["features_complete"], [True])

    def test_model_decides_columns_order_and_completeness(self):
        ps, _ = load_prediction_module(self)
        rows = [{"product_in_cart": 1, "brand": "apple", "extra": 9}, {"brand": "lạ"}]
        df, complete = ps.prepare_features(rows, ["brand", "product_in_cart"], {"brand": {"apple": 4}})
        self.assertEqual(list(df.columns), ["brand", "product_in_cart"])
        self.assertEqual(df.values.tolist(), [[4, 1], [-1, 0]])
        self.assertEqual(complete, [True, False])

    def test_weekday_is_encoded_like_in_training(self):
        ps, _ = load_prediction_module(self)
        for value in (2, 2.0):
            df, _ = ps.prepare_features([{"event_weekday": value}], ["event_weekday"], {"event_weekday": {"2": 0}})
            self.assertEqual(df["event_weekday"].tolist(), [0])

    def test_prediction_error_is_reported_not_raised(self):
        svc, _ = self.make()

        out = asyncio.run(svc([{"price": "abc"}]))

        self.assertIn("success", out)


def load_main_module(tc):
    """main.py với fastapi/ray giả: predict() là coroutine gọi trực tiếp được."""
    c = Cleanup(tc)

    class HTTPException(Exception):
        def __init__(self, status_code, detail):
            super().__init__(detail)
            self.status_code, self.detail = status_code, detail

    class App:
        def get(self, path):
            return lambda fn: fn
        post = get

    class Counter:
        def __init__(self, name, description="", tag_keys=None):
            description.encode("ascii")  # Ray thật ném lỗi ở đây và replica không khởi động được
            self.seen = []

        def inc(self, value=1, tags=None):
            self.seen.append(tags["features"])

    passthrough = lambda *a, **k: (lambda cls: cls)  # noqa: E731
    serve = types.SimpleNamespace(deployment=passthrough, ingress=passthrough)
    ray = types.ModuleType("ray")
    ray.serve = serve
    ray_serve = types.ModuleType("ray.serve")
    ray_serve.metrics = types.SimpleNamespace(Counter=Counter)
    bindable = types.SimpleNamespace(bind=lambda **k: None)
    otel = types.ModuleType("opentelemetry")
    otel.trace = otel.metrics = mock.MagicMock()
    for n, m in {
        "fastapi": types.SimpleNamespace(FastAPI=App, HTTPException=HTTPException),
        "fastapi.responses": types.SimpleNamespace(Response=lambda content, media_type: content),
        "pydantic": types.SimpleNamespace(BaseModel=object),
        "ray": ray, "ray.serve": ray_serve, "opentelemetry": otel,
        "opentelemetry.trace": types.SimpleNamespace(SpanKind=types.SimpleNamespace(SERVER=1)),
        "telemetry": types.SimpleNamespace(setup_telemetry=lambda *a, **k: False),
        "online_feature_service": types.SimpleNamespace(OnlineFeatureService=bindable),
        "prediction_service": types.SimpleNamespace(PredictionService=bindable),
    }.items():
        c.install(n, m)
    path = os.path.join(SERVING, "main.py")
    with open(path) as f:
        source = f.read().split("# Serve app cho RayService")[0]  # bỏ phần bind ở mức module
    module = types.ModuleType("serving_main")
    exec(compile(source, path, "exec"), module.__dict__)
    return module, HTTPException


class Api(unittest.TestCase):
    def call(self, features, prediction):
        main, self.http_error = load_main_module(self)

        async def get_features(user_id, product_id):
            return {"success": True, "features": features}

        async def predict(rows):
            return dict(prediction)

        self.api = main.APIIngress(types.SimpleNamespace(remote=get_features), types.SimpleNamespace(remote=predict))
        return self.api.predict([types.SimpleNamespace(user_id=1, product_id=2)])

    FULL = {"brand": ["b"], "price": [1.0], "event_weekday": [0], "category_code_level1": ["x"],
            "category_code_level2": ["y"], "activity_count": [0]}

    def test_model_error_is_http_500_without_details(self):
        request = self.call(self.FULL, {"success": False, "predictions": [], "error": "bí mật"})
        with self.assertRaises(self.http_error) as e:
            asyncio.run(request)
        self.assertEqual((e.exception.status_code, e.exception.detail), (500, "Prediction failed"))
        self.assertEqual(self.api._predictions.seen, [])

    def test_missing_features_are_reported(self):
        result = {"success": True, "predictions": [0.1], "features_complete": [False]}
        out = json.loads(asyncio.run(self.call({}, result)))
        self.assertEqual((out["features_complete"], self.api._predictions.seen), ([False], ["missing"]))
        result["features_complete"] = [True]
        out = json.loads(asyncio.run(self.call(self.FULL, result)))
        self.assertEqual((out["features_complete"], self.api._predictions.seen), ([True], ["complete"]))


if __name__ == "__main__":
    unittest.main()
