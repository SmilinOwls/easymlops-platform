"""OpenTelemetry cho từng tiến trình Ray Serve (mỗi replica là một actor/tiến trình riêng).

Trước đây chỉ replica APIIngress cấu hình exporter và trỏ cứng vào http://otel-collector:4317, nên span của
PredictionService/OnlineFeatureService không bao giờ được xuất. Nay mỗi tiến trình tự cấu hình một lần,
và chỉ khi OTEL_EXPORTER_OTLP_ENDPOINT được đặt (không đặt = no-op, không có exporter nào gọi ra ngoài).
"""
import os

_configured = False


def telemetry_enabled(env=None) -> bool:
    env = os.environ if env is None else env
    return bool(env.get("OTEL_EXPORTER_OTLP_ENDPOINT", "").strip())


def setup_telemetry(default_service_name: str = "serving") -> bool:
    global _configured
    if _configured or not telemetry_enabled():
        return _configured

    from opentelemetry import metrics, trace
    from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    endpoint = os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"].strip()
    insecure = os.getenv("OTEL_EXPORTER_OTLP_INSECURE", "true").lower() == "true"
    resource = Resource.create({"service.name": os.getenv("OTEL_SERVICE_NAME", default_service_name)})

    provider = TracerProvider(resource=resource)
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint, insecure=insecure)))
    trace.set_tracer_provider(provider)

    reader = PeriodicExportingMetricReader(OTLPMetricExporter(endpoint=endpoint, insecure=insecure))
    metrics.set_meter_provider(MeterProvider(resource=resource, metric_readers=[reader]))

    _configured = True
    return True
