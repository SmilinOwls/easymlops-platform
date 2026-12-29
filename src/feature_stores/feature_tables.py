"""Định nghĩa bảng feature (offline store) dùng chung cho ingest_stream.py và Job feast-apply.

`feast apply` kiểm tra nguồn dữ liệu nên bảng phải tồn tại trước; trước đây bảng chỉ được tạo khi
ingest_stream chạy, mà ingest_stream lại cần registry đã `feast apply` (vòng phụ thuộc).
Chạy độc lập: `python -m feature_tables` (đọc POSTGRES_* từ biến môi trường).
"""
import os

from loguru import logger

TABLE_NAME = "streaming_features"
VIEW_NAME = "session_features"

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


# Vị trí của bản ghi trong Kafka. Kèm timestamp vì offset bắt đầu lại từ 0 khi Kafka được tạo lại.
SOURCE_COLUMNS = {
    "kafka_partition": "INTEGER",
    "kafka_offset": "BIGINT",
    "kafka_timestamp_ms": "BIGINT",
}


def _view_sql(schema: str) -> str:
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sql", f"{VIEW_NAME}.sql")
    with open(path, encoding="utf-8") as f:
        return f.read().replace("{schema}", schema)


def schema_statements(schema: str, table: str = TABLE_NAME) -> list:
    """Idempotent. Dòng cũ có giá trị NULL nên không vướng unique index."""
    added = {**SOURCE_COLUMNS, "event_type": "TEXT"}
    columns = ", ".join(f"ADD COLUMN IF NOT EXISTS {n} {t}" for n, t in added.items())
    return [
        # feast-apply và feast-ingest khởi động cùng lúc: DDL song song có thể lỗi
        "SELECT pg_advisory_xact_lock(hashtext('feature_store_schema'))",
        f"ALTER TABLE {schema}.{table} {columns}",
        f"CREATE UNIQUE INDEX IF NOT EXISTS uq_{table}_source "
        f"ON {schema}.{table} ({', '.join(SOURCE_COLUMNS)})",
        f"CREATE INDEX IF NOT EXISTS ix_{table}_session ON {schema}.{table} (user_session)",
        f"CREATE OR REPLACE VIEW {schema}.{VIEW_NAME} AS {_view_sql(schema)}",
    ]


def ensure_schema(engine, schema: str) -> None:
    with engine.begin() as conn:
        for statement in schema_statements(schema):
            conn.exec_driver_sql(statement)


def starting_position(engine, schema: str, table: str = TABLE_NAME) -> dict:
    """Option Kafka cho Spark khi pod khởi động (checkpoint trong /tmp mất theo container).

    Tiếp tục từ partition chậm nhất đã ghi; phần đọc lặp bị unique index loại bỏ.
    """
    from sqlalchemy import text

    with engine.connect() as conn:
        resume_ms = conn.execute(
            text(
                f"SELECT min(m) FROM (SELECT max(kafka_timestamp_ms) AS m FROM {schema}.{table} "
                "WHERE kafka_timestamp_ms IS NOT NULL GROUP BY kafka_partition) p"
            )
        ).scalar()
        if resume_ms is not None:
            return {
                "startingTimestamp": str(resume_ms),
                "startingOffsetsByTimestampStrategy": "latest",
            }
        has_rows = conn.execute(text(f"SELECT EXISTS (SELECT 1 FROM {schema}.{table})")).scalar()
    # Bảng có dữ liệu cũ chưa ghi vị trí Kafka: đọc lại sẽ sinh trùng, nên giữ hành vi cũ đúng một lần này
    return {"startingOffsets": "latest" if has_rows else "earliest"}


def read_session_features(engine, schema: str, sessions: list):
    """Feature của mọi sự kiện thuộc các phiên này, theo đúng view mà training dùng."""
    import pandas as pd
    from sqlalchemy import text

    query = text(f"SELECT * FROM {schema}.{VIEW_NAME} WHERE user_session = ANY(:sessions)")
    with engine.connect() as conn:
        return pd.read_sql(query, conn, params={"sessions": sessions})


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
        ensure_schema(writer.engine, writer.db_schema)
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
