import os
import sys
import threading
import time
import warnings
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import pyspark.sql.functions as F
from feast import FeatureStore
from feast.data_source import PushMode
from feast.infra.contrib.spark_kafka_processor import (
    SparkKafkaProcessor,
    SparkProcessorConfig,
)
from loguru import logger
from feature_batch import write_features
from feature_tables import (
    SOURCE_COLUMNS,
    ensure_feature_tables,
    read_session_features,
    starting_position,
)
from offline_write_batch import PostgreSQLOfflineWriter
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql.types import (
    ArrayType,
    FloatType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# Ignore all warnings
warnings.filterwarnings("ignore")

# Set up logging
logger.remove()
logger.add(sys.stdout, level="DEBUG")
LOG_DIR = os.getenv("LOG_DIR", "logs")
os.makedirs(LOG_DIR, exist_ok=True)
logger.add(os.path.join(LOG_DIR, "ingest_stream.log"), level="DEBUG")

# Kafka environment variables
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_INPUT_TOPIC = os.getenv("KAFKA_INPUT_TOPIC", "tracking.user_behavior.validated")
# Giới hạn mỗi micro-batch: khi đọc bù sau sự cố, batch quá lớn làm pod OOM
KAFKA_MAX_OFFSETS_PER_TRIGGER = os.getenv("KAFKA_MAX_OFFSETS_PER_TRIGGER", "5000")

# PostgreSQL environment variables
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5433"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "dwh")
POSTGRES_SCHEMA = os.getenv("POSTGRES_SCHEMA", "feature_store")
POSTGRES_USER = os.getenv("POSTGRES_USER", "dwh")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "dwh")

# Schema for the nested "payload"
PAYLOAD_SCHEMA = StructType(
    [
        StructField("event_time", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", IntegerType(), True),
        StructField("category_id", StringType(), True),
        StructField("category_code", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", FloatType(), True),
        StructField("user_id", IntegerType(), True),
        StructField("user_session", StringType(), True),
    ]
)

# Top-level event schema
EVENT_SCHEMA = StructType(
    [
        StructField(
            "schema",
            StructType(
                [
                    StructField("type", StringType(), True),
                    StructField(
                        "fields",
                        ArrayType(
                            StructType(
                                [
                                    StructField("name", StringType(), True),
                                    StructField("type", StringType(), True),
                                ]
                            )
                        ),
                        True,
                    ),
                ]
            ),
            True,
        ),
        StructField("payload", PAYLOAD_SCHEMA, True),
        StructField(
            "metadata",
            StructType(
                [
                    StructField("processed_at", StringType(), True),
                ]
            ),
            True,
        ),
        StructField("valid", StringType(), True),
        StructField("error_message", StringType(), True),
        StructField("error_type", StringType(), True),
    ]
)

# Set Spark packages using the config instead of environment variables
SPARK_PACKAGES = (
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
    "org.apache.spark:spark-avro_2.12:3.5.0,"
    "org.apache.kafka:kafka-clients:3.4.0"
)

# Create SparkSession
spark = (
    SparkSession.builder.master(os.getenv("SPARK_MASTER", "local[*]"))
    .appName("feast-feature-ingestion")
    .config("spark.jars.packages", SPARK_PACKAGES)
    .config("spark.sql.shuffle.partitions", 8)
    .config("spark.streaming.kafka.maxRatePerPartition", 100)
    .config("spark.streaming.backpressure.enabled", True)
    .config("spark.kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .config("spark.kafka.subscribe", KAFKA_INPUT_TOPIC)
    .config("spark.kafka.failOnDataLoss", "false")
    .getOrCreate()
)

# Initialize PostgreSQL writer after SparkSession initialization
postgres_writer = PostgreSQLOfflineWriter(
    host=POSTGRES_HOST,
    port=POSTGRES_PORT,
    database=POSTGRES_DB,
    db_schema=POSTGRES_SCHEMA,
    user=POSTGRES_USER,
    password=POSTGRES_PASSWORD,
)

# Initialize the FeatureStore
store = FeatureStore(repo_path=os.getenv("FEAST_REPO_PATH", "."))

# Session data tracking (optional usage)
session_activity_counts = defaultdict(int)
session_last_seen = defaultdict(datetime.now)
SESSION_TIMEOUT = timedelta(hours=24)


def initialize_feature_tables():
    """Initialize feature tables in PostgreSQL if they don't exist."""
    ensure_feature_tables(postgres_writer)


FEATURE_COLUMNS = [
    "event_timestamp",
    "user_id",
    "product_id",
    "user_session",
    "price",
    "brand",
    "category_code_level1",
    "category_code_level2",
    "event_weekday",
    "activity_count",
    "is_purchased",
    "event_type",
]


def build_features(events: DataFrame) -> DataFrame:
    """Biến sự kiện đã validate thành feature, mỗi sự kiện một dòng.

    Làm việc thẳng trên DataFrame của Spark: đi vòng qua pandas làm mất schema, và batch có cột
    toàn NULL (ví dụ mọi sự kiện đều thiếu brand) sẽ lỗi CANNOT_DETERMINE_TYPE.
    """
    spark_df = events.filter(F.col("valid") == "VALID")

    # Ensure we have a proper event_timestamp column
    if "event_time" in spark_df.columns:
        spark_df = spark_df.withColumnRenamed("event_time", "event_timestamp")

    # Convert event_timestamp to timestamp and handle invalid timestamps
    spark_df = spark_df.withColumn(
        "event_timestamp",
        F.when(
            F.col("event_timestamp").contains("UTC"),
            F.to_timestamp(
                F.regexp_replace(F.col("event_timestamp"), " UTC$", ""),
                "yyyy-MM-dd HH:mm:ss",
            ),
        ).otherwise(
            F.to_timestamp(F.col("event_timestamp"), "yyyy-MM-dd HH:mm:ss")
        ),
    )

    # Drop rows with invalid timestamps
    spark_df = spark_df.filter(F.col("event_timestamp").isNotNull())

    # activity_count và event_weekday chỉ còn dùng cho model cũ (tới v4); model mới dùng feature phiên
    # trong sql/session_features.sql. Bỏ cả hai khi không còn cần rollback về model cũ.
    window_spec = Window.partitionBy("user_session")
    spark_df = spark_df.withColumn(
        "activity_count",
        F.size(F.collect_set(F.struct("user_id", "product_id")).over(window_spec)),
    )

    # Fill missing fields with defaults
    spark_df = spark_df.fillna(
        {"price": 0.0, "brand": "", "category_code": "", "event_type": ""}
    )

    # Split category_code into two levels using split and regexp_replace
    spark_df = spark_df.withColumn(
        "category_code_level1",
        F.regexp_replace(
            F.split(F.col("category_code"), "\\.", 2).getItem(0), "null", ""
        ),
    ).withColumn(
        "category_code_level2",
        F.regexp_replace(
            F.split(F.col("category_code"), "\\.", 2).getItem(1), "null", ""
        ),
    )

    # Calculate weekday from timestamp
    spark_df = spark_df.withColumn(
        "event_weekday", F.dayofweek(F.col("event_timestamp")) - 1
    )

    # Derived feature: is_purchased
    spark_df = spark_df.withColumn("event_type", F.lower("event_type")).withColumn(
        "is_purchased", F.when(F.col("event_type") == "purchase", 1).otherwise(0)
    )

    # Cast columns to correct types
    spark_df = (
        spark_df.withColumn("user_id", F.col("user_id").cast("long"))
        .withColumn("product_id", F.col("product_id").cast("long"))
        .withColumn("price", F.col("price").cast("double"))
        .withColumn("event_weekday", F.col("event_weekday").cast("integer"))
        .withColumn("activity_count", F.col("activity_count").cast("long"))
        .withColumn("is_purchased", F.col("is_purchased").cast("integer"))
    )

    # Filter out rows with null or invalid values
    spark_df = spark_df.filter(
        # Remove rows with null values in any column
        F.col("user_id").isNotNull()
        & F.col("product_id").isNotNull()
        & F.col("price").isNotNull()
        & F.col("brand").isNotNull()
        & F.col("category_code_level1").isNotNull()
        & F.col("category_code_level2").isNotNull()
        & F.col("user_session").isNotNull()
        &
        # Remove rows with empty strings in text columns
        (F.trim(F.col("brand")) != "")
        & (F.trim(F.col("category_code_level1")) != "")
        & (F.trim(F.col("category_code_level2")) != "")
        & (F.trim(F.col("user_session")) != "")
        &
        # Additional data quality checks
        (F.col("user_id") > 0)
        & (F.col("product_id") > 0)
        & (F.col("price") >= 0)
        & (F.col("activity_count") > 0)
        & (F.col("event_weekday").between(0, 6))
    )

    return spark_df.select(*FEATURE_COLUMNS, *SOURCE_COLUMNS)


def process_batch(events: DataFrame, batch_id: int) -> None:
    try:
        df = build_features(events).toPandas()
        logger.info(f"Batch {batch_id}: {len(df)} feature rows")
        write_features(
            df,
            write_offline=lambda rows: postgres_writer.write_batch(
                df=rows, table_name="streaming_features"
            ),
            read_features=lambda sessions: read_session_features(
                postgres_writer.engine, POSTGRES_SCHEMA, sessions
            ),
            write_online=lambda rows: store.write_to_online_store(
                "streaming_features", rows
            ),
        )
    except Exception as e:
        # Không nuốt lỗi: Spark sẽ commit offset và mất batch.
        # Ném lên thì query dừng, pod khởi động lại và đọc tiếp từ vị trí đã ghi (starting_position).
        logger.exception(f"Error processing batch {batch_id}: {str(e)}")
        raise


class ValidatedEventsProcessor(SparkKafkaProcessor):
    """
    Custom Kafka processor that reads from validated events,
    writes every event to the offline store and the latest row per entity to the online store.
    """

    def _ingest_stream_data(self):
        from pyspark.sql.functions import col, from_json

        logger.debug("Starting stream ingestion from validated events topic...")
        position = starting_position(postgres_writer.engine, POSTGRES_SCHEMA)
        logger.info(f"Kafka starting position: {position}")
        stream_df = (
            self.spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", KAFKA_INPUT_TOPIC)
            .options(**position)
            .option("maxOffsetsPerTrigger", KAFKA_MAX_OFFSETS_PER_TRIGGER)
            .option("failOnDataLoss", "false")
            .load()
        )

        # Parse JSON
        parsed_df = stream_df.select(
            from_json(col("value").cast("string"), EVENT_SCHEMA).alias("data"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            F.expr("unix_millis(timestamp)").alias("kafka_timestamp_ms"),
        ).select(
            *SOURCE_COLUMNS,
            F.col("data.payload.event_time").alias("event_timestamp"),
            F.col("data.payload.event_type"),
            F.col("data.payload.product_id"),
            F.col("data.payload.category_id"),
            F.col("data.payload.category_code"),
            F.col("data.payload.brand"),
            F.col("data.payload.price"),
            F.col("data.payload.user_id"),
            F.col("data.payload.user_session"),
            F.col("data.valid"),
            F.col("data.metadata.processed_at"),
        )

        return parsed_df

    def _write_stream_data(self, df, to):
        # Bản gốc của Feast chỉ giữ sự kiện mới nhất của mỗi cặp user/product trong batch TRƯỚC khi
        # gọi preprocess_fn, nên offline store thiếu sự kiện. Ở đây chỉ online store mới gộp.
        query = (
            df.writeStream.outputMode("update")
            .option("checkpointLocation", "/tmp/checkpoint/")
            .trigger(processingTime=self.processing_time)
            .foreachBatch(process_batch)
            .start()
        )
        query.awaitTermination(timeout=self.query_timeout)
        return query


# SparkProcessorConfig
ingestion_config = SparkProcessorConfig(
    mode="spark",
    source="kafka",
    spark_session=spark,
    processing_time="4 seconds",
    query_timeout=30,
)


def wait_for_registry(interval_seconds: int = 5) -> None:
    """Chờ `feast apply` của đúng phiên bản này (Job PostSync, chạy sau khi pod này đã lên).

    Ghi theo registry cũ sẽ thiếu feature mới, và Feast không ghi đè dòng có cùng event_timestamp nữa.
    """
    from features_view import streaming_features

    expected = {field.name for field in streaming_features.features}
    while True:
        try:
            store.refresh_registry()
            view = store.get_stream_feature_view("streaming_features")
            missing = expected - {field.name for field in view.features}
            if not missing:
                return
            reason = f"missing features {sorted(missing)}"
        except Exception as e:
            reason = f"{type(e).__name__}: {e}"
        logger.warning(f"Waiting for feast apply: {reason}")
        time.sleep(interval_seconds)


def _get_offline_start_date():
    """
    Return the earliest event timestamp in the Feast offline table.

    materialize_incremental() only starts at the previous materialization
    checkpoint (or now - TTL on the first run). It is therefore not suitable
    for the initial historical backfill when the source data is years old.
    """
    from sqlalchemy import text

    with postgres_writer.engine.connect() as connection:
        earliest = connection.execute(
            text(
                "SELECT MIN(event_timestamp) "
                "FROM feature_store.session_features"
            )
        ).scalar_one_or_none()

    if earliest is None:
        return None

    # PostgreSQL TIMESTAMP WITHOUT TIME ZONE values in this dataset represent UTC.
    if earliest.tzinfo is None:
        earliest = earliest.replace(tzinfo=timezone.utc)
    return earliest.astimezone(timezone.utc)


def run_materialization():
    """
    Backfill the complete offline history once, then materialize incrementally
    every hour. Re-running the backfill after a pod restart is idempotent for
    Feast online keys and prevents a lost checkpoint from hiding old features.
    """
    # Do not start the hourly incremental loop until the historical backfill
    # succeeds. Retry periodically if PostgreSQL or Redis is temporarily down.
    while True:
        try:
            start_date = _get_offline_start_date()
            if start_date is None:
                logger.warning(
                    "Offline feature table is empty; skipping historical backfill."
                )
            else:
                end_date = datetime.now(timezone.utc)
                logger.info(
                    "Starting full historical materialization for streaming_features "
                    f"from {start_date.isoformat()} to {end_date.isoformat()}."
                )
                store.materialize(
                    start_date=start_date,
                    end_date=end_date,
                    feature_views=["streaming_features"],
                )
                logger.info("Historical feature materialization completed.")
            break
        except Exception:
            logger.exception(
                "Historical materialization failed; retrying in 5 minutes."
            )
            time.sleep(300)

    while True:
        try:
            logger.info("Starting incremental materialization job...")
            store.materialize_incremental(
                end_date=datetime.now(timezone.utc),
                feature_views=["streaming_features"],
            )
            logger.info("Incremental materialization completed successfully.")
        except Exception:
            logger.exception("Incremental materialization failed.")
        time.sleep(3600)


if __name__ == "__main__":
    try:
        # Initialize feature tables in PostgreSQL
        initialize_feature_tables()

        wait_for_registry()

        # Retrieve your streaming Feature View definition from the repo
        sfv = store.get_stream_feature_view("streaming_features")

        # Start a background thread to materialize every hour
        materialization_thread = threading.Thread(
            target=run_materialization, daemon=True
        )
        materialization_thread.start()
        logger.info("Background materialization thread started")

        # Initialize the processor
        processor = ValidatedEventsProcessor(
            config=ingestion_config,
            fs=store,
            sfv=sfv,  # Stream Feature View
        )

        # Start ingestion in ONLINE push mode
        logger.info(f"Starting feature ingestion from topic: {KAFKA_INPUT_TOPIC}")
        query = processor.ingest_stream_feature_view(PushMode.ONLINE)
        query.awaitTermination()

    except Exception as e:
        logger.error(f"Failed to start feature ingestion: {str(e)}")
        raise
