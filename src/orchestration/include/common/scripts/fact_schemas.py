from typing import Dict, List


class FactEventSchema:
    """Schema for fact events table"""

    table_schema: Dict[str, str] = {
        "event_id": "BIGSERIAL PRIMARY KEY",
        "event_type": "VARCHAR(50)",
        "user_id": "BIGINT REFERENCES dwh.dim_user(user_id)",
        "product_id": "BIGINT REFERENCES dwh.dim_product(product_id)",
        "category_id": "BIGINT REFERENCES dwh.dim_category(category_id)",
        "event_date": "DATE REFERENCES dwh.dim_date(event_date)",
        "event_timestamp": "TIMESTAMP",
        "user_session": "VARCHAR(255)",
        "events_in_session": "INTEGER",
        # Khoá chống trùng: chạy lại DAG / retry không sinh bản ghi lặp (ON CONFLICT DO NOTHING)
        "record_hash": "VARCHAR(64)",
    }
    # Chạy trước khi tạo index: nâng cấp bảng đã tồn tại từ phiên bản cũ
    migrations: List[str] = [
        "ALTER TABLE dwh.fact_events ADD COLUMN IF NOT EXISTS record_hash VARCHAR(64)",
    ]
    indexes: List[str] = [
        "CREATE UNIQUE INDEX uq_fact_events_record_hash ON dwh.fact_events (record_hash)",
        "CREATE INDEX idx_fact_events_user_id ON dwh.fact_events (user_id)",
        "CREATE INDEX idx_fact_events_product_id ON dwh.fact_events (product_id)",
        "CREATE INDEX idx_fact_events_category_id ON dwh.fact_events (category_id)",
        "CREATE INDEX idx_fact_events_event_date ON dwh.fact_events (event_date)",
        "CREATE INDEX idx_fact_events_event_type ON dwh.fact_events (event_type)",
        "CREATE INDEX idx_fact_events_user_session ON dwh.fact_events (user_session)",
    ]
