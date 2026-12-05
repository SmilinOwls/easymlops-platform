from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any, Dict

from airflow.models import Variable

S3_DEFAULT_BASE_PREFIX = "topics/tracking.user_behavior.validated/"


@dataclass
class DataPipelineConfig:
    backend: str  # "adls" (AKS) | "s3" (MinIO khi chạy docker compose)
    container_name: str  # container ADLS hoặc bucket S3
    base_prefix: str  # S3: "topics/<topic>/", ADLS: ""
    account_url: str  # chỉ ADLS: https://<account>.dfs.core.windows.net
    s3_conn_id: str
    schema_registry_url: str
    schema_subject: str
    batch_size: int
    max_records: int

    def __post_init__(self):
        if self.backend not in ("adls", "s3"):
            raise ValueError("backend must be 'adls' or 's3'")
        if not self.container_name:
            raise ValueError("container_name cannot be empty")
        if self.backend == "adls" and not self.account_url:
            raise ValueError("account_url is required for the adls backend")
        if self.batch_size <= 0:
            raise ValueError("batch_size must be positive")
        if self.max_records <= 0:
            raise ValueError("max_records must be positive")

    def prefix_for(self, ts: datetime) -> str:
        """Prefix của 1 giờ dữ liệu theo data_interval_start (UTC), khớp layout Flink/S3 sink."""
        return (
            f"{self.base_prefix}year={ts:%Y}/month={ts:%m}/day={ts:%d}/hour={ts:%H}"
        )

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "DataPipelineConfig":
        return cls(**d)

    @classmethod
    def from_airflow_variables(cls) -> "DataPipelineConfig":
        backend = Variable.get("DATA_LAKE_BACKEND", default_var="s3")
        adls = backend == "adls"
        return cls(
            backend=backend,
            container_name=Variable.get(
                "DATA_LAKE_CONTAINER",
                default_var="validated-events" if adls else "validated-events-bucket",
            ),
            base_prefix=Variable.get(
                "DATA_LAKE_BASE_PREFIX",
                default_var="" if adls else S3_DEFAULT_BASE_PREFIX,
            ),
            account_url=Variable.get("ADLS_ACCOUNT_URL", default_var=""),
            s3_conn_id=Variable.get("S3_CONN_ID", default_var="minio_conn"),
            schema_registry_url=Variable.get(
                "SCHEMA_REGISTRY_URL", default_var="http://schema-registry:8081"
            ),
            schema_subject=Variable.get(
                "SCHEMA_SUBJECT", default_var="user_behavior_raw_schema_v1"
            ),
            batch_size=int(Variable.get("BATCH_SIZE", default_var="1000")),
            # XCom chỉ phù hợp dữ liệu nhỏ: giới hạn số bản ghi mỗi lần chạy
            max_records=int(Variable.get("MAX_RECORDS_PER_RUN", default_var="500000")),
        )
