from typing import Any, Dict

import requests
from loguru import logger
from ray import serve
from opentelemetry import trace
from opentelemetry.propagate import inject
from opentelemetry.trace import SpanKind


@serve.deployment(num_replicas=1)
class OnlineFeatureService:
    def __init__(self, feature_retrieval_url: str, timeout_seconds: float = 5.0):
        self.feature_retrieval_url = feature_retrieval_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.session = requests.Session()
        self.tracer = trace.get_tracer(__name__)

    def __call__(self, user_id: int, product_id: int) -> Dict[str, Any]:
        try:
            with self.tracer.start_as_current_span("feast.get_online_features", kind=SpanKind.CLIENT) as span:
                span.set_attribute("feature_store.user_id", user_id)
                span.set_attribute("feature_store.product_id", product_id)
                headers = {}
                inject(headers)
                response = self.session.post(
                    f"{self.feature_retrieval_url}/features",
                    json={"user_id": user_id, "product_id": product_id},
                    headers=headers,
                    timeout=self.timeout_seconds,
                )
                response.raise_for_status()
                payload = response.json()
                if not isinstance(payload, dict):
                    raise ValueError("Feast API returned a non-object payload")
                return {"success": True, "features": payload}
        except requests.Timeout:
            logger.warning("Feast request timed out after {}s", self.timeout_seconds)
            return {"success": False, "error": "feature_store_timeout"}
        except requests.RequestException as exc:
            logger.exception("Feast API request failed")
            return {"success": False, "error": str(exc)}
        except Exception as exc:
            logger.exception("Unexpected Feast feature retrieval error")
            return {"success": False, "error": str(exc)}
