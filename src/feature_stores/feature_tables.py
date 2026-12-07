"""Định nghĩa bảng feature (offline store) dùng chung cho ingest_stream.py và Job feast-apply.

`feast apply` kiểm tra nguồn dữ liệu nên bảng phải tồn tại trước; trước đây bảng chỉ được tạo khi
ingest_stream chạy, mà ingest_stream lại cần registry đã `feast apply` (vòng phụ thuộc).
Chạy độc lập: `python -m feature_tables` (đọc POSTGRES_* từ biến môi trường).
"""
import os

from loguru import logger

TABLE_NAME = "streaming_features"

FEATURE_NAMES = [
    "price",
    "brand",
    "category_code_level1",
    "category_code_level2",
    "event_weekday",
    "activity_count",
    "is_purchased",
]
FEATURE_TYPES = [
    "float64",  # price
    "string",  # brand
    "string",  # category_code_level1
    "string",  # category_code_level2
    "int32",  # event_weekday
    "int64",  # activity_count
    "int32",  # is_purchased
]
ENTITY_NAMES = ["user_id", "product_id", "user_session", "event_timestamp"]
ENTITY_TYPES = ["int64", "int64", "string", "datetime64[ns]"]


def ensure_feature_tables(writer) -> None:
    """Tạo bảng nếu chưa có. Lỗi được ném lên (writer.create_table_from_features trả False khi lỗi)."""
    try:
        ok = writer.create_table_from_features(
            table_name=TABLE_NAME,
            feature_names=FEATURE_NAMES,
            feature_types=FEATURE_TYPES,
            entity_names=ENTITY_NAMES,
            entity_types=ENTITY_TYPES,
        )
        if ok is False:
            raise RuntimeError(f"Không tạo được bảng {TABLE_NAME}")
        logger.info("Successfully initialized feature tables in PostgreSQL")
    except Exception as e:
        logger.error(f"Failed to initialize feature tables: {str(e)}")
        raise


if __name__ == "__main__":
    from offline_write_batch import PostgreSQLOfflineWriter

    ensure_feature_tables(
        PostgreSQLOfflineWriter(
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=int(os.getenv("POSTGRES_PORT", "5433")),
            database=os.getenv("POSTGRES_DB", "dwh"),
            db_schema=os.getenv("POSTGRES_SCHEMA", "feature_store"),
            user=os.getenv("POSTGRES_USER", "dwh"),
            password=os.getenv("POSTGRES_PASSWORD", "dwh"),
        )
    )
