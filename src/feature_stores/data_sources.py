import os
from datetime import timedelta

from feast import KafkaSource
from feast.data_format import JsonFormat
from feast.infra.offline_stores.contrib.postgres_offline_store.postgres_source import (
    PostgreSQLSource,
)

# Trước đây hard-code localhost:9092; trên AKS đặt KAFKA_BOOTSTRAP_SERVERS=tracking-kafka-bootstrap.kafka.svc:9092
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_VALIDATED_TOPIC = os.getenv("KAFKA_INPUT_TOPIC", "tracking.user_behavior.validated")


def read_sql_file(filename):
    """Read SQL query from file."""
    current_dir = os.path.dirname(os.path.abspath(__file__))
    sql_path = os.path.join(current_dir, "sql", filename)
    with open(sql_path, "r") as f:
        return f.read().strip()


# Batch source for validated events (historical data)
validated_events_batch = PostgreSQLSource(
    name="validated_events_batch",
    query=read_sql_file("validated_events.sql"),
    timestamp_field="event_timestamp",
    created_timestamp_column="source_timestamp",  # xếp thứ tự các sự kiện cùng giây
)

# Stream source for real-time events from Kafka
validated_events_stream = KafkaSource(
    name="validated_events_stream",
    kafka_bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    topic=KAFKA_VALIDATED_TOPIC,
    timestamp_field="event_timestamp",
    batch_source=validated_events_batch,
    message_format=JsonFormat(
        schema_json="""
        {
            "type": "record",
            "name": "feature_event",
            "fields": [
                {"name": "user_id", "type": "int"},
                {"name": "product_id", "type": "int"},
                {"name": "event_timestamp", "type": "string"},
                {"name": "event_type", "type": "string"},
                {"name": "price", "type": "float"},
                {"name": "category_code", "type": "string"},
                {"name": "category_code_level1", "type": "string"},
                {"name": "category_code_level2", "type": "string"},
                {"name": "brand", "type": "string"},
                {"name": "activity_count", "type": "int"},
                {"name": "event_weekday", "type": "int"},
                {"name": "is_purchased", "type": "int"},
                {"name": "user_session", "type": "string"}
            ]
        }
        """
    ),
    description="Stream of feature events from Kafka",
    tags={"team": "ml_team"},
    watermark_delay_threshold=timedelta(minutes=1),
)
