import json
from typing import List

from fastapi import FastAPI, HTTPException
from fastapi.responses import Response
from online_feature_service import OnlineFeatureService
from opentelemetry import metrics, trace
from opentelemetry.trace import SpanKind
from prediction_service import PredictionService
from pydantic import BaseModel
from serving_config import load_settings
from telemetry import setup_telemetry

from ray import serve
from ray.serve import metrics as serve_metrics

app = FastAPI()




@serve.deployment(num_replicas=1)
@serve.ingress(app)
class APIIngress:
    class PredictionRequest(BaseModel):
        user_id: int = 530834332
        product_id: int = 1005073
        user_session: str = "040d0e0b-0a40-4d40-bdc9-c9252e877d9c"

    def __init__(
        self,
        feature_service: OnlineFeatureService,
        prediction_service: PredictionService,
    ):
        self._feature_service = feature_service
        self._prediction_service = prediction_service
        self._FEATURE_COLUMNS = [
            "brand",
            "price",
            "event_weekday",
            "category_code_level1",
            "category_code_level2",
            "activity_count",
        ]

        # Prometheus: ray_serving_predictions_total. API vẫn trả lời khi thiếu feature (user/product mới),
        # nên tỷ lệ thiếu là dấu hiệu duy nhất cho thấy online store trống.
        self._predictions = serve_metrics.Counter(
            "serving_predictions",
            description="Predictions by feature completeness",  # Ray chỉ nhận ASCII
            tag_keys=("features",),
        )

        # Initialize telemetry
        self._setup_telemetry()

    def _setup_telemetry(self):
        # Exporter chỉ bật khi có OTEL_EXPORTER_OTLP_ENDPOINT; không thì tracer/meter là no-op
        setup_telemetry("serving-api")

        # Get tracer and meter
        self.tracer = trace.get_tracer(__name__)
        self.meter = metrics.get_meter(__name__)

        # Create metrics
        self.request_counter = self.meter.create_counter(
            name="request_counter",
            description="Counts the number of requests",
            unit="1",
        )

        self.request_duration = self.meter.create_histogram(
            name="request_duration",
            description="Duration of requests",
            unit="ms",
        )

    @app.get("/healthz")
    async def healthz(self):
        return {"status": "ok"}

    @app.post("/predict")
    async def predict(self, requests: List[PredictionRequest]):
        # Start the main request span
        with self.tracer.start_as_current_span(
            "predict_request", kind=SpanKind.SERVER
        ) as request_span:
            # Add request metadata
            request_span.set_attribute("request_count", len(requests))

            # Increment request counter
            self.request_counter.add(1, {"endpoint": "root"})

            features = []

            # Get features from online store for each request
            with self.tracer.start_span("process_requests") as process_span:  # noqa: F841
                for request in requests:
                    # Get online features with propagated context
                    feature_result = await self._feature_service.remote(
                        user_id=request.user_id, product_id=request.product_id
                    )

                    if not feature_result["success"]:
                        raise HTTPException(
                            status_code=500,
                            detail=f"Failed to get features for user_id={request.user_id}, product_id={request.product_id}: {feature_result['error']}",
                        )

                    # Convert feature lists to single values
                    feature_dict = {}
                    for key, value in feature_result["features"].items():
                        feature_dict[key] = (
                            value[0] if isinstance(value, list) else value
                        )

                    features.append(feature_dict)

                # Filter features
                features = [
                    {
                        key: feature[key]
                        for key in self._FEATURE_COLUMNS
                        if key in feature
                    }
                    for feature in features
                ]

                complete = [
                    all(feature.get(key) is not None for key in self._FEATURE_COLUMNS)
                    for feature in features
                ]

                # Get predictions with propagated context
                result = await self._prediction_service.remote(features)
                if not result["success"]:
                    # Chi tiết nằm trong log của PredictionService
                    raise HTTPException(status_code=500, detail="Prediction failed")

                result["features_complete"] = complete
                for ok in complete:
                    self._predictions.inc(tags={"features": "complete" if ok else "missing"})

                # Load to json
                result_json = json.dumps(result)

            return Response(
                content=result_json,
                media_type="application/json",
            )


# Serve app cho RayService (import_path: main:entrypoint). KHÔNG gọi ray.init/serve.start ở mức module:
# trong cluster Serve đã chạy sẵn, gọi lại sẽ lỗi hoặc tự mở kết nối thứ hai.
settings = load_settings()
feature_service = OnlineFeatureService.bind(feature_retrieval_url=settings.feature_retrieval_url)
prediction_service = PredictionService.bind(
    model_name=settings.model_name, mlflow_uri=settings.mlflow_uri
)
entrypoint = APIIngress.bind(feature_service, prediction_service)
