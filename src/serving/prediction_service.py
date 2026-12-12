import asyncio
import os
import time
from typing import Dict, List

import mlflow
import pandas as pd
import xgboost as xgb
from loguru import logger
from mlflow.tracking import MlflowClient
from opentelemetry import trace
from ray import serve

MODEL_ALIAS = os.getenv("MLFLOW_MODEL_ALIAS", "current")


@serve.deployment(num_replicas=1, health_check_period_s=30, health_check_timeout_s=10)
class PredictionService:
    def __init__(self, model_name: str, mlflow_uri: str):
        self.model_name = model_name
        self.mlflow_uri = mlflow_uri
        self._model_state = None
        self.tracer = trace.get_tracer(__name__)
        self.reload_interval = max(5.0, float(os.getenv("MODEL_RELOAD_INTERVAL_SECONDS", "60")))
        self._last_check = 0.0
        self._reload_lock = asyncio.Lock()
        mlflow.set_tracking_uri(self.mlflow_uri)
        self._load_model()

    def _load_model(self):
        """Tải model và mappings trước; chỉ hoán đổi trạng thái khi cả hai đã tải thành công."""
        with self.tracer.start_as_current_span("model.load") as span:
            client = MlflowClient(tracking_uri=self.mlflow_uri)
            model_version = client.get_model_version_by_alias(self.model_name, MODEL_ALIAS)
            version = str(model_version.version)
            model = mlflow.xgboost.load_model(f"models:/{self.model_name}/{version}")
            mappings = mlflow.artifacts.load_dict(
                f"runs:/{model_version.run_id}/category_mappings.json"
            )
            # Hoán đổi một tham chiếu duy nhất để model, mappings và version luôn đồng bộ giữa các request.
            self._model_state = (model, mappings, version)
            span.set_attribute("model.name", self.model_name)
            span.set_attribute("model.version", version)
            logger.info("Loaded model {} version {} (alias={})", self.model_name, version, MODEL_ALIAS)

    def _maybe_reload(self):
        try:
            latest = MlflowClient(tracking_uri=self.mlflow_uri).get_model_version_by_alias(
                self.model_name, MODEL_ALIAS
            )
            current_version = self._model_state[2] if self._model_state else None
            if str(latest.version) != str(current_version):
                logger.info("Model alias changed: {} -> {}", current_version, latest.version)
                self._load_model()
        except Exception:
            current_version = self._model_state[2] if self._model_state else None
            logger.exception("Model alias check/reload failed; retaining version {}", current_version)

    async def _reload_if_due(self):
        if time.monotonic() - self._last_check < self.reload_interval:
            return
        if self._reload_lock.locked():
            return
        async with self._reload_lock:
            self._last_check = time.monotonic()
            await asyncio.to_thread(self._maybe_reload)

    async def __call__(self, features: List[Dict]) -> Dict:
        await self._reload_if_due()
        state = self._model_state
        if state is None:
            return {"predictions": [], "success": False, "error": "model_not_loaded"}
        model, mappings, version = state
        try:
            with self.tracer.start_as_current_span("model.predict") as span:
                span.set_attribute("model.version", str(version))
                df = pd.DataFrame(features)
                categorical_cols = ["brand", "category_code_level1", "category_code_level2"]
                numeric_types = {
                    "price": "float32", "event_weekday": "int32",
                    "activity_count": "int32", "user_id": "int32", "product_id": "int32",
                }
                for col, dtype in numeric_types.items():
                    if col in df:
                        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(dtype)
                for col in categorical_cols:
                    if col in df:
                        df[col] = df[col].map(mappings.get(col, {})).fillna(-1).astype("int32")
                dmatrix = xgb.DMatrix(
                    df, enable_categorical=True,
                    feature_types=["c" if col in categorical_cols else "q" for col in df.columns],
                )
                predictions = model.predict(dmatrix)
                span.set_attribute("prediction.count", len(predictions))
                return {"predictions": predictions.tolist(), "success": True, "model_version": version}
        except Exception as exc:
            logger.exception("Prediction failed using model version {}", version)
            return {"predictions": [], "success": False, "model_version": version, "error": str(exc)}
