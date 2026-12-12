import os
import time
from typing import List

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from opentelemetry import metrics, trace
from opentelemetry.sdk.resources import Resource
from pydantic import BaseModel
from ray import serve

from online_feature_service import OnlineFeatureService
from prediction_service import PredictionService

app = FastAPI(title="EasyMLOps Prediction API", version="1.0.0")


class PredictionRequest(BaseModel):
    user_id: int = 530834332
    product_id: int = 1005073
    user_session: str = "040d0e0b-0a40-4d40-bdc9-c9252e877d9c"


def setup_telemetry():
    """OpenTelemetry là tùy chọn; nếu không có endpoint, dịch vụ chỉ ghi log."""
    endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "").strip()
    enabled = os.getenv("OTEL_ENABLED", "false").lower() == "true" and bool(endpoint)
    resource = Resource.create({
        "service.name": os.getenv("OTEL_SERVICE_NAME", "prediction-serving"),
        "service.version": os.getenv("SERVICE_VERSION", "dev"),
        "deployment.environment": os.getenv("ENVIRONMENT", "student"),
    })
    if enabled:
        try:
            from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
            from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
            from opentelemetry.sdk.metrics import MeterProvider
            from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
            from opentelemetry.sdk.trace import TracerProvider
            from opentelemetry.sdk.trace.export import BatchSpanProcessor

            insecure = os.getenv("OTEL_EXPORTER_OTLP_INSECURE", "true").lower() == "true"
            provider = TracerProvider(resource=resource)
            provider.add_span_processor(BatchSpanProcessor(
                OTLPSpanExporter(endpoint=endpoint, insecure=insecure)
            ))
            trace.set_tracer_provider(provider)
            reader = PeriodicExportingMetricReader(
                OTLPMetricExporter(endpoint=endpoint, insecure=insecure),
                export_interval_millis=int(os.getenv("OTEL_METRIC_EXPORT_INTERVAL_MS", "30000")),
            )
            metrics.set_meter_provider(MeterProvider(resource=resource, metric_readers=[reader]))
            return trace.get_tracer(__name__), metrics.get_meter(__name__), True
        except Exception:
            import logging
            logging.getLogger(__name__).exception("OTel setup failed; using log-only mode")
    return trace.get_tracer(__name__), metrics.get_meter(__name__), False


tracer, meter, telemetry_enabled = setup_telemetry()
request_counter = meter.create_counter("prediction_requests", unit="1")
request_duration = meter.create_histogram("prediction_request_duration", unit="ms")


@serve.deployment(num_replicas=1, health_check_period_s=15, health_check_timeout_s=10)
@serve.ingress(app)
class APIIngress:
    def __init__(self, feature_service, prediction_service):
        self.feature_service = feature_service
        self.prediction_service = prediction_service
        self.feature_columns = [
            "brand", "price", "event_weekday", "category_code_level1",
            "category_code_level2", "activity_count",
        ]

    @app.get("/healthz")
    async def healthz(self):
        return {"status": "ok", "telemetry": "otlp" if telemetry_enabled else "log-only"}

    @app.post("/predict")
    async def predict(self, requests: List[PredictionRequest]):
        started = time.perf_counter()
        request_counter.add(1, {"endpoint": "/predict"})
        try:
            with tracer.start_as_current_span("predict_request") as span:
                span.set_attribute("request.count", len(requests))
                if not requests:
                    raise HTTPException(status_code=422, detail="Request batch must not be empty")
                features = []
                for request in requests:
                    result = await self.feature_service.remote(
                        user_id=request.user_id, product_id=request.product_id
                    )
                    if not result.get("success"):
                        raise HTTPException(status_code=502, detail="Online feature retrieval failed")
                    row = {
                        key: value[0] if isinstance(value, list) and value else value
                        for key, value in result["features"].items()
                    }
                    missing = [key for key in self.feature_columns if key not in row]
                    if missing:
                        raise HTTPException(status_code=422, detail=f"Missing Feast features: {missing}")
                    features.append({key: row[key] for key in self.feature_columns})
                prediction = await self.prediction_service.remote(features)
                if not prediction.get("success"):
                    raise HTTPException(status_code=500, detail="Model prediction failed")
                return JSONResponse(content=prediction)
        finally:
            request_duration.record((time.perf_counter() - started) * 1000, {"endpoint": "/predict"})


feature_service = OnlineFeatureService.bind(
    feature_retrieval_url=os.getenv("FEAST_API_URL", "http://feature-retrieval.feast.svc:8001"),
    timeout_seconds=float(os.getenv("FEAST_TIMEOUT_SECONDS", "5")),
)
prediction_service = PredictionService.bind(
    model_name=os.getenv("MLFLOW_MODEL_NAME", "purchase_prediction_model"),
    mlflow_uri=os.getenv("MLFLOW_TRACKING_URI", "http://mlflow.mlflow.svc:5000"),
)
entrypoint = APIIngress.bind(feature_service, prediction_service)
