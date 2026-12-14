import asyncio
import os
import time
from typing import Dict, List

import pandas as pd
import xgboost as xgb
import logging
logger = logging.getLogger(__name__)
from opentelemetry import trace
from opentelemetry.trace import SpanKind
from telemetry import setup_telemetry

import mlflow
from mlflow.tracking import MlflowClient
from ray import serve

MODEL_ALIAS = "current"


@serve.deployment(num_replicas=1)
class PredictionService:
    def __init__(self, model_name: str, mlflow_uri: str):
        self.model_name = model_name
        self.mlflow_uri = mlflow_uri
        self.model = None
        self.category_mappings = None
        self.model_version = None
        setup_telemetry("serving-predict")
        self.tracer = trace.get_tracer(__name__)
        # Tự nạp lại khi alias "current" trỏ sang version mới (trước đây phải restart thủ công)
        self.reload_interval = float(os.getenv("MODEL_RELOAD_INTERVAL_SECONDS", "60"))
        self._last_check = time.monotonic()
        self._reload_lock = asyncio.Lock()
        self._load_model()

    def _load_model(self):
        """Nạp model + mappings của version đang giữ alias, rồi hoán đổi nguyên tử."""
        try:
            with self.tracer.start_as_current_span("load_model") as span:
                mlflow.set_tracking_uri(self.mlflow_uri)
                client = MlflowClient()

                model_version = client.get_model_version_by_alias(
                    self.model_name, MODEL_ALIAS
                )
                span.set_attribute("model.version", model_version.version)
                run_id = model_version.run_id

                # Nạp theo đúng version (không theo alias) để model và mappings luôn cùng một bản
                model = mlflow.xgboost.load_model(
                    f"models:/{self.model_name}/{model_version.version}"
                )
                try:
                    mappings = mlflow.artifacts.load_dict(
                        f"runs:/{run_id}/category_mappings.json"
                    )
                except Exception as e:
                    logger.error(f"Failed to load category mappings: {str(e)}")
                    raise

                # Chỉ gán sau khi cả hai nạp thành công
                self.model, self.category_mappings = model, mappings
                self.model_version = model_version.version
                logger.info(
                    f"Loaded {self.model_name} v{self.model_version} and category mappings"
                )

        except Exception as e:
            logger.error(f"Failed to load model: {str(e)}")
            raise

    def _maybe_reload(self):
        """Chạy trong thread. Lỗi khi reload không làm hỏng model đang phục vụ."""
        try:
            latest = MlflowClient(self.mlflow_uri).get_model_version_by_alias(
                self.model_name, MODEL_ALIAS
            )
            if latest.version != self.model_version:
                logger.info(f"Alias '{MODEL_ALIAS}': v{self.model_version} -> v{latest.version}")
                self._load_model()
        except Exception as e:
            logger.warning(f"Model reload check failed, giữ v{self.model_version}: {e}")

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
        # Giữ tham chiếu cục bộ: một request dùng đúng một cặp model/mappings dù có reload giữa chừng
        model, mappings, version = self.model, self.category_mappings, self.model_version
        try:
            with self.tracer.start_as_current_span(
                "predict", kind=SpanKind.SERVER
            ) as span:
                span.set_attribute("feature_count", len(features))
                span.set_attribute("model.version", str(version))

                with self.tracer.start_span("prepare_features") as prep_span:  # noqa: F841
                    df = pd.DataFrame(features)

                    numeric_cols = {
                        "price": "float32",
                        "event_weekday": "int32",
                        "activity_count": "int32",
                        "user_id": "int32",
                        "product_id": "int32",
                    }
                    for col, dtype in numeric_cols.items():
                        if col in df.columns:
                            df[col] = (
                                pd.to_numeric(df[col], errors="coerce")
                                .fillna(0)
                                .astype(dtype)
                            )

                    categorical_cols = [
                        "brand",
                        "category_code_level1",
                        "category_code_level2",
                    ]
                    for col in categorical_cols:
                        if col in df.columns:
                            mapping = mappings.get(col, {})
                            df[col] = df[col].map(mapping).fillna(-1).astype("int32")

                    logger.debug(f"DataFrame dtypes after conversion: {df.dtypes}")

                    # Huấn luyện mã hoá danh mục thành số nguyên (label encoding) và KHÔNG bật categorical
                    # nên DMatrix cũng phải là số thường; khai báo "c" ở đây làm model hiểu 0..N là danh mục.
                    dmatrix = xgb.DMatrix(df)

                with self.tracer.start_span("model_predict") as predict_span:
                    predictions = model.predict(dmatrix)
                    predict_span.set_attribute("prediction_count", len(predictions))

                return {
                    "predictions": predictions.tolist(),
                    "success": True,
                    "model_version": version,
                }

        except Exception as e:
            logger.error(f"Prediction failed: {str(e)}")
            logger.error(
                f"DataFrame dtypes: {df.dtypes if 'df' in locals() else 'DataFrame not created'}"
            )
            logger.error(f"Features received: {features}")
            return {"predictions": [], "success": False, "error": str(e)}
