"""Cấu hình serving đọc từ biến môi trường (ConfigMap `serving-config` trên AKS)."""
import os
from dataclasses import dataclass


@dataclass(frozen=True)
class ServingSettings:
    feature_retrieval_url: str
    model_name: str
    mlflow_uri: str


def load_settings(env=None) -> ServingSettings:
    env = os.environ if env is None else env
    return ServingSettings(
        feature_retrieval_url=env.get("FEATURE_RETRIEVAL_URL", "http://feature-retrieval.feast.svc:8001"),
        model_name=env.get("MODEL_NAME", "purchase_prediction_model"),
        mlflow_uri=env.get("MLFLOW_TRACKING_URI", "http://mlflow.mlflow.svc:5000"),
    )
