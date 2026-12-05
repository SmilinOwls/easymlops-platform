import os
import time
from datetime import datetime
from typing import Any, Dict

from include.common.ingest_logic import (
    checkpoint_key,
    load_checkpoint,
    read_files,
    save_checkpoint,
)
from include.common.object_store import make_store
from include.config.data_pipeline_config import DataPipelineConfig
from loguru import logger

from airflow.decorators import task
from airflow.exceptions import AirflowSkipException

logger = logger.bind(name=__name__)


@task()
def check_storage_connection(config: Dict[str, Any]) -> bool:
    """Kiểm tra truy cập data lake (ADLS hoặc MinIO)."""
    cfg = DataPipelineConfig.from_dict(config)
    try:
        make_store(cfg).check()
        return True
    except Exception as e:
        raise RuntimeError(f"Failed to connect to data lake ({cfg.backend}): {e}")


@task.sensor(poke_interval=30, timeout=900, mode="reschedule")
def wait_for_flush(data_interval_end=None, settle_seconds: int = 120) -> bool:
    """Flink đệm tối đa ADLS_FLUSH_SECONDS trước khi ghi: chờ qua hết giờ + một khoảng đệm."""
    now = datetime.now(tz=data_interval_end.tzinfo)
    return (now - data_interval_end).total_seconds() >= settle_seconds


@task(retries=3, max_active_tis_per_dag=16)
def ingest_raw_data(
    config: Dict[str, Any], storage_ok: bool, data_interval_start=None
) -> Dict[str, Any]:
    """Đọc dữ liệu của đúng 1 giờ (data_interval). KHÔNG ghi checkpoint ở đây:
    checkpoint chỉ được commit sau khi gold load thành công (xem commit_checkpoint)."""
    start = time.time()
    cfg = DataPipelineConfig.from_dict(config)
    store = make_store(cfg)
    prefix = cfg.prefix_for(data_interval_start)

    all_keys = store.list_keys(prefix)
    all_keys.discard(checkpoint_key(prefix))
    processed = load_checkpoint(store, prefix)
    todo = sorted(all_keys - processed)
    logger.info(f"{prefix}: {len(all_keys)} files, {len(processed)} đã xử lý, {len(todo)} mới")
    if not todo:
        raise AirflowSkipException(f"Không có file mới trong {prefix}")

    result = read_files(
        store,
        todo,
        max_records=cfg.max_records,
        max_workers=os.cpu_count() or 4,
        chunk_size=cfg.batch_size,
    )
    if result["errors"]:
        logger.warning(f"{len(result['errors'])} file lỗi, ví dụ: {result['errors'][:3]}")
    if result["truncated"]:
        logger.warning(
            f"Đạt MAX_RECORDS_PER_RUN={cfg.max_records}: các file còn lại sẽ được đọc khi chạy lại task này"
        )
    if not result["records"]:
        raise AirflowSkipException("Không có bản ghi hợp lệ")

    logger.info(
        f"Đọc {len(result['records'])} bản ghi / {len(result['processed_keys'])} file "
        f"trong {time.time() - start:.1f}s"
    )
    return {
        "data": result["records"],
        "processed_keys": result["processed_keys"],
        "prefix": prefix,
        "error_files": len(result["errors"]),
    }


@task()
def commit_checkpoint(config: Dict[str, Any], ingested: Dict[str, Any], loaded: Any) -> int:
    """Chạy sau khi load DWH thành công (phụ thuộc vào `loaded`): đánh dấu file đã xử lý."""
    cfg = DataPipelineConfig.from_dict(config)
    store = make_store(cfg)
    prefix = ingested["prefix"]
    keys = load_checkpoint(store, prefix) | set(ingested["processed_keys"])
    save_checkpoint(store, prefix, keys)
    return len(keys)
