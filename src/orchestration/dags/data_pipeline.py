from datetime import timedelta
from typing import Any, Dict

import pendulum
from airflow.decorators import dag, task
from airflow.utils.task_group import TaskGroup
from data_pipeline.bronze.ingest_raw_data import (
    check_storage_connection,
    commit_checkpoint,
    ingest_raw_data,
    wait_for_flush,
)
from data_pipeline.bronze.validate_raw_data import validate_raw_data
from data_pipeline.gold.load_to_dwh import load_dimensions_and_facts
from data_pipeline.silver.transform_data import transform_data
from include.config.data_pipeline_config import DataPipelineConfig

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=60),
    "execution_timeout": timedelta(hours=1),
}


@task
def load_config() -> Dict[str, Any]:
    """Đọc Airflow Variables lúc chạy (không phải lúc parse DAG) rồi truyền dạng dict."""
    return DataPipelineConfig.from_airflow_variables().to_dict()


@dag(
    dag_id="data_pipeline",
    default_args=default_args,
    description="Data lake (ADLS/MinIO) -> bronze -> silver -> gold (Data Warehouse)",
    schedule="@hourly",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["data_lake", "data_warehouse"],
    max_active_runs=3,
    doc_md=__doc__,
)
def data_pipeline():
    """
    ### Data Pipeline DAG
    Mỗi lần chạy xử lý đúng 1 giờ dữ liệu (`data_interval_start`):
    * Bronze: chờ Flink flush xong, ingest, validate
    * Silver: transform, khử trùng
    * Gold: nạp dim/fact (idempotent qua `record_hash`), tạo view
    * Cuối cùng mới commit checkpoint, nên lỗi ở giữa không làm mất file đã đọc.
    Không có dữ liệu ở bước nào => các task phía sau tự skip.
    """
    cfg = load_config()

    with TaskGroup("bronze_layer_group"):
        storage_ok = check_storage_connection(cfg)
        settled = wait_for_flush()
        raw = ingest_raw_data(cfg, storage_ok)
        settled >> raw
        validated = validate_raw_data(raw)

    with TaskGroup("silver_layer_group"):
        transformed = transform_data(validated)

    with TaskGroup("gold_layer_group"):
        loaded = load_dimensions_and_facts(transformed)

    commit_checkpoint(cfg, raw, loaded)


data_pipeline_dag = data_pipeline()
