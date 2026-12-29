"""Ghi một micro-batch feature: offline store nhận mọi sự kiện, online store chỉ nhận dòng mới nhất.

Chỉ dùng pandas để test được mà không cần Spark.
"""
import pandas as pd

ENTITY_KEYS = ["user_id", "product_id"]
# event_timestamp chỉ chính xác tới giây: hai sự kiện cùng giây xếp theo thứ tự vào Kafka
EVENT_ORDER = ["event_timestamp", "kafka_timestamp_ms", "kafka_offset"]


def latest_per_entity(df: pd.DataFrame) -> pd.DataFrame:
    return (
        df.sort_values(EVENT_ORDER, kind="stable")
        .drop_duplicates(ENTITY_KEYS, keep="last")
        .reset_index(drop=True)
    )


def write_features(df: pd.DataFrame, feature_cols: list, write_offline, write_online) -> None:
    """Offline trước: nếu online lỗi, pod khởi động lại và materialize lại Redis từ offline store."""
    if df.empty:
        return
    write_offline(df)
    write_online(latest_per_entity(df)[feature_cols])
