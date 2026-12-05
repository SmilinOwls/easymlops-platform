import glob
import os
from typing import List, Optional


def default_jars_path() -> str:
    """Thư mục chứa connector jar. Trong image Docker jar nằm sẵn ở /opt/flink/lib nên
    không cần add_jars; chỉ dùng khi chạy cục bộ (uv run) hoặc đặt FLINK_JARS_PATH."""
    return os.getenv(
        "FLINK_JARS_PATH", f"{os.getcwd()}/src/streaming/connectors/config/jars"
    )


def add_kafka_jars(env, jars_path: Optional[str] = None) -> List[str]:
    """Thêm jar nếu thư mục tồn tại, bỏ qua nếu không (khi jar đã có trong /opt/flink/lib)."""
    path = jars_path or default_jars_path()
    jars = sorted(glob.glob(os.path.join(path, "*.jar")))
    if jars:
        env.add_jars(*[f"file://{j}" for j in jars])
    return jars
