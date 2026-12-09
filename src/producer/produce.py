import argparse
import json
import os
import random
from time import sleep

import pandas as pd
from dotenv import load_dotenv
from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic

load_dotenv()

OUTPUT_TOPICS = os.getenv("KAFKA_OUTPUT_TOPICS", "tracking.raw_user_behavior")
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9092")
SCHEMA_REGISTRY_SERVER = os.getenv(
    "KAFKA_SCHEMA_REGISTRY_URL", "http://schema-registry:8081"
)
# Producer này là công cụ demo/loadtest, KHÔNG deploy vào production.
# Mặc định giữ hành vi demo (10% event lỗi, 20 event/s); loadtest đặt INVALID_RATIO=0, SEND_INTERVAL_SECONDS=0.
INVALID_RATIO = float(os.getenv("PRODUCER_INVALID_RATIO", "0.1"))
SEND_INTERVAL_SECONDS = float(os.getenv("PRODUCER_SEND_INTERVAL_SECONDS", "0.05"))
PARTITIONS = int(os.getenv("PRODUCER_TOPIC_PARTITIONS", "12"))
REPLICATION_FACTOR = int(os.getenv("PRODUCER_TOPIC_REPLICATION", "1"))
# Trên AKS không có Schema Registry (Flink kiểm tra bằng schema nhúng trong từng message): đặt false.
USE_REGISTRY = os.getenv("SCHEMA_REGISTRY_ENABLED", "true").lower() == "true"
# Mặc định (true) giữ hành vi cũ: xoá topic trước khi gửi. TUYỆT ĐỐI để false khi Flink đang chạy.
TEARDOWN = os.getenv("PRODUCER_TEARDOWN", "true").lower() == "true"
MAX_RECORDS = int(os.getenv("PRODUCER_MAX_RECORDS", "0"))  # 0 = gửi hết file
DATA_PATH = os.getenv("PRODUCER_DATA_PATH", "data/sample.parquet")

parser = argparse.ArgumentParser()
parser.add_argument(
    "-m",
    "--mode",
    default="setup",
    choices=["setup", "teardown"],
    help="Whether to setup or teardown a Kafka topic with driver stats events. Setup will teardown before beginning emitting events.",
)
parser.add_argument(
    "-b",
    "--bootstrap_servers",
    default=BOOTSTRAP_SERVERS,
    help="Where the bootstrap server is",
)
parser.add_argument(
    "-s",
    "--schema_registry_server",
    default=SCHEMA_REGISTRY_SERVER,
    help="Where to host schema",
)
parser.add_argument(
    "-c",
    "--avro_schemas_path",
    default=os.path.join(os.path.dirname(__file__), "avro_schemas"),
    help="Folder containing all generated avro schemas",
)

args = parser.parse_args()

# Define some constants
NUM_DEVICES = 1


def create_topic(admin, topic_name):
    # Create topic if not exists
    try:
        topic = NewTopic(
            name=topic_name, num_partitions=PARTITIONS, replication_factor=REPLICATION_FACTOR
        )
        admin.create_topics([topic])
        print(f"A new topic {topic_name} has been created!")
    except Exception:
        print(f"Topic {topic_name} already exists. Skipping creation!")
        pass


def create_streams(servers, avro_schemas_path, schema_registry_client):
    producer = None
    admin = None

    # Add retry logic for Kafka connection
    for _ in range(10):
        try:
            producer = KafkaProducer(
                bootstrap_servers=servers,
                value_serializer=str.encode,  # Simple string encoding
                batch_size=16384,  # Increase batch size (default 16384)
                buffer_memory=33554432,  # 32MB buffer memory
                compression_type="gzip",  # Enable compression
                linger_ms=50,  # Wait up to 50ms to batch messages
                acks=1,  # Only wait for leader acknowledgment
            )
            admin = KafkaAdminClient(bootstrap_servers=servers)
            print("SUCCESS: instantiated Kafka admin and producer")
            break
        except Exception as e:
            print(
                f"Trying to instantiate admin and producer with bootstrap servers {servers} with error {e}"
            )
            sleep(10)
            pass

    if producer is None or admin is None:
        raise RuntimeError(f"Không kết nối được Kafka tại {servers} sau 10 lần thử")

    # Add retry logic for schema registry (bỏ qua khi SCHEMA_REGISTRY_ENABLED=false)
    if schema_registry_client is not None:
        for _ in range(10):
            try:
                schema_registry_client.get_subjects()
                print("SUCCESS: connected to schema registry")
                break
            except Exception as e:
                print(
                    f"Failed to connect to schema registry: {e}. Retrying in 10 seconds..."
                )
                sleep(10)
        else:
            raise Exception("Failed to connect to schema registry after 10 attempts")

    # Load the Avro schema
    avro_schema_path = f"{avro_schemas_path}/ecommerce_events.avsc"
    with open(avro_schema_path, "r") as f:
        parsed_avro_schema = json.loads(f.read())

    # Load data and prepare for batch processing
    try:
        df = pd.read_parquet(DATA_PATH)
        if MAX_RECORDS > 0:
            df = df.head(MAX_RECORDS)
        total = len(df)
        print(f"Loaded {total} records from {DATA_PATH}")

        def format_record(row):
            record = {
                "event_time": str(row["event_time"]),
                "event_type": str(row["event_type"]),
                "product_id": int(row["product_id"]),
                "category_id": int(row["category_id"]),
                "category_code": str(row["category_code"])
                if pd.notnull(row["category_code"])
                else None,
                "brand": str(row["brand"]) if pd.notnull(row["brand"]) else None,
                # Cố ý sinh giá âm để kiểm thử nhánh invalid (mặc định 10%)
                "price": -100 if random.random() < INVALID_RATIO else float(row["price"]),
                "user_id": int(row["user_id"]),
                "user_session": str(row["user_session"]),
            }

            formatted_record = {
                "schema": {"type": "struct", "fields": parsed_avro_schema["fields"]},
                "payload": record,
            }
            return json.dumps(formatted_record)

        # Sinh lười từng bản ghi: trước đây dựng sẵn cả danh sách JSON (1 triệu dòng ≈ vài GB RAM)
        records = (format_record(row) for _, row in df.iterrows())

    except Exception as e:
        print(f"Error loading/processing parquet file: {e}")
        return

    # Get topic name and create it if needed
    topic_name = OUTPUT_TOPICS
    create_topic(admin, topic_name=topic_name)

    # Register schema if needed
    if schema_registry_client is not None:
        from schema_registry.client import schema

        schema_version_info = schema_registry_client.check_version(
            f"{topic_name}-schema", schema.AvroSchema(parsed_avro_schema)
        )
        if schema_version_info is not None:
            schema_id = schema_version_info.schema_id
            print(f"Found existing schema ID: {schema_id}. Skipping creation!")
        else:
            schema_id = schema_registry_client.register(
                f"{topic_name}-schema", schema.AvroSchema(parsed_avro_schema)
            )
            print(f"Registered new schema with ID: {schema_id}")

    # Batch send records
    print(f"Starting to send records (invalid_ratio={INVALID_RATIO}, interval={SEND_INTERVAL_SECONDS}s)...")
    sent = 0
    for i, record in enumerate(records):
        producer.send(topic_name, value=record)
        sent += 1

        if i % 1000 == 0:
            print(f"Sent {i} records")

        if SEND_INTERVAL_SECONDS > 0:
            sleep(SEND_INTERVAL_SECONDS)

    # Make sure all messages are sent
    producer.flush()
    print(f"Finished sending {sent} records")


def teardown_stream(topic_name, servers=["localhost:9092"]):
    try:
        admin = KafkaAdminClient(bootstrap_servers=servers)
        print(admin.delete_topics([topic_name]))
        print(f"Topic {topic_name} deleted")
    except Exception as e:
        print(str(e))
        pass


if __name__ == "__main__":
    parsed_args = vars(args)
    mode = parsed_args["mode"]
    servers = parsed_args["bootstrap_servers"]
    schema_registry_server = parsed_args["schema_registry_server"]

    # Tear down all previous streams (PRODUCER_TEARDOWN=false trên cluster: topic do Strimzi quản lý)
    if TEARDOWN:
        print("Tearing down all existing topics!")
        for device_id in range(NUM_DEVICES):
            try:
                teardown_stream(OUTPUT_TOPICS, [servers])
            except Exception as e:
                print(f"Topic device_{device_id} does not exist. Skipping...! {e}")
    else:
        print("PRODUCER_TEARDOWN=false: giữ nguyên topic hiện có")

    if mode == "setup":
        avro_schemas_path = parsed_args["avro_schemas_path"]
        schema_registry_client = None
        if USE_REGISTRY:
            from schema_registry.client import SchemaRegistryClient

            schema_registry_client = SchemaRegistryClient(url=schema_registry_server)
        create_streams([servers], avro_schemas_path, schema_registry_client)
