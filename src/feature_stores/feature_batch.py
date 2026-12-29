"""Ghi một micro-batch: offline store nhận mọi sự kiện, online store nhận dòng mới nhất của mỗi cặp.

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


def write_features(events: pd.DataFrame, write_offline, read_features, write_online) -> None:
    """Offline trước, rồi đọc feature từ view (cùng định nghĩa với training) để ghi online.

    Nếu online lỗi, pod khởi động lại và materialize lại Redis từ offline store.
    """
    if events.empty:
        return
    write_offline(events)
    features = read_features(events["user_session"].unique().tolist())
    touched = events[ENTITY_KEYS].drop_duplicates()
    latest = latest_per_entity(features.merge(touched, on=ENTITY_KEYS))
    # Batch đọc lại sau restart có thể chỉ gồm dòng cũ không có event_type, view bỏ qua các dòng đó.
    # Feast báo IndexError khi ghi bảng rỗng.
    if not latest.empty:
        write_online(latest)
