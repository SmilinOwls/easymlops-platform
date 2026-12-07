import glob
import os
from typing import List, Optional

# Chỉ 2 jar này được job Flink dùng (khớp code cũ). Thư mục jars còn chứa nhiều jar khác
# (flink-avro*, flink-table-api-java, jackson*, avro, postgresql, kafka-connect-*, kafka-schema-registry*)
# KHÔNG được nạp: flink-table-api-java trùng với bản có sẵn trong Flink, jackson/avro dễ xung đột classpath.
REQUIRED_JAR_PATTERNS = ("flink-connector-kafka-*.jar", "kafka-clients-*.jar")


def default_jars_path() -> str:
    """Thư mục chứa connector jar khi chạy cục bộ (uv run). Trong image Docker jar đã nằm
    ở /opt/flink/lib nên không cần add_jars."""
    return os.getenv(
        "FLINK_JARS_PATH", f"{os.getcwd()}/src/streaming/connectors/config/jars"
    )


def select_jars(jars_path: str) -> List[str]:
    found: List[str] = []
    for pattern in REQUIRED_JAR_PATTERNS:
        found.extend(sorted(glob.glob(os.path.join(jars_path, pattern))))
    return found


def add_kafka_jars(env, jars_path: Optional[str] = None) -> List[str]:
    """Thêm đúng 2 jar Kafka nếu có trong thư mục; bỏ qua nếu không (jar đã ở /opt/flink/lib)."""
    jars = select_jars(jars_path or default_jars_path())
    if jars:
        env.add_jars(*[f"file://{j}" for j in jars])
    return jars
