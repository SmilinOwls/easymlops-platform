import os
from datetime import timedelta
from pathlib import Path

import pendulum

from ray import tune

# Ray configuration
CONN_ID = "ray_conn"
FOLDER_PATH = Path(__file__).parent.parent / "ray_scripts"
DAGS_PATH = Path(__file__).parent.parent


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, default))


def _float(name: str, default: float) -> float:
    return float(os.getenv(name, default))


# Pip lúc chạy tải lại cả bộ thư viện cho MỖI job. Image Ray (images/ray) đã cài sẵn nên trên AKS
# đặt RAY_RUNTIME_PIP=false (biến này được đọc trong tiến trình Airflow, lúc parse DAG).
_RAY_PIP = [
    "ray[train,tune]==2.40.0",
    "xgboost_ray==0.1.19",
    "xgboost==2.0.3",
    "pandas==1.3.0",
    "astro-provider-ray==0.3.0",
    "boto3>=1.34.90",
    "pyOpenSSL==23.2.0",
    "cryptography==41.0.7",
    "urllib3<2.0.0",
    "tensorboardX==2.6.2",
    "pyarrow",
    "optuna==4.1.0",
    "mlflow==2.19.0",
    "loguru",
]

_RUNTIME_ENV = {
    "working_dir": str(FOLDER_PATH),
    "py_modules": [str(DAGS_PATH)],
}
if os.getenv("RAY_RUNTIME_PIP", "true").lower() == "true":
    _RUNTIME_ENV["pip"] = _RAY_PIP

RAY_TASK_CONFIG = {
    "conn_id": CONN_ID,
    "runtime_env": _RUNTIME_ENV,
    "num_cpus": _int("RAY_TASK_NUM_CPUS", 10),
    "poll_interval": 5,
    "xcom_task_key": "dashboard",
}

# Object storage cho checkpoint (MinIO cục bộ). Phase 5 sẽ chuyển sang ADLS.
MINIO_CONFIG = {
    "endpoint_override": os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
    "access_key": os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
    "secret_key": os.getenv("MINIO_SECRET_KEY", "minioadmin"),
    "allow_bucket_creation": True,
}


def get_filesystem():
    """Filesystem cho Ray Train/Tune (checkpoint). STORAGE_BACKEND=adls dùng Workload Identity qua adlfs;
    mặc định s3 (MinIO, chạy docker compose). Đường dẫn dạng "<container>/<prefix>" như `model_path`."""
    if os.getenv("STORAGE_BACKEND", "s3").lower() == "adls":
        import logging

        import adlfs
        import pyarrow.fs as pafs

        # SDK Azure log từng request ở mức INFO (hàng nghìn dòng khi Ray đồng bộ checkpoint)
        logging.getLogger("azure").setLevel(logging.WARNING)

        # KHÔNG truyền đối tượng credential vào adlfs: Ray Tune/Train pickle filesystem để gửi sang các
        # actor, fsspec pickle lại bằng chính tham số khởi tạo, mà credential async (aiohttp, asyncio,
        # contextvars) không pickle được => "TypeError: cannot pickle 'Context' object".
        # anon=False để adlfs tự dựng DefaultAzureCredential (Workload Identity) trong từng tiến trình.
        fs = adlfs.AzureBlobFileSystem(account_name=os.environ["ADLS_ACCOUNT"], anon=False)
        return pafs.PyFileSystem(pafs.FSSpecHandler(fs))
    import pyarrow.fs as pafs

    return pafs.S3FileSystem(**MINIO_CONFIG)


# Training Configuration (mặc định giữ nguyên giá trị demo; production đặt qua env)
TRAINING_CONFIG = {
    "model_path": "model-checkpoints/final-model/xgb_model",
    "test_size": 0.3,
    "num_workers": _int("TRAIN_NUM_WORKERS", 3),
    "resources_per_worker": {"CPU": _int("TRAIN_CPUS_PER_WORKER", 2)},
    "use_gpu": False,
    "num_boost_round": _int("TRAIN_NUM_BOOST_ROUND", 1),
    # CPU dành cho actor điều phối của Ray Train. Mặc định Ray giữ 1 CPU; đặt 0 để dành chỗ cho worker.
    "trainer_cpus": _float("TRAIN_TRAINER_CPUS", 0),
}

# XGBoost Parameters
XGBOOST_PARAMS = {
    "objective": "binary:logistic",
    "eval_metric": ["logloss", "error", "rmse", "mae", "auc"],
    "tree_method": "hist",
    "max_depth": _int("XGB_MAX_DEPTH", 1),
    "eta": 0.3,
    "subsample": 0.8,
    "colsample_bytree": 0.8,
}

# Feature Configuration
FEATURE_COLUMNS = [
    "brand",
    "price",
    "event_weekday",
    "category_code_level1",
    "category_code_level2",
    "activity_count",
    "is_purchased",
]

CATEGORICAL_COLUMNS = [
    "brand",
    "event_weekday",
    "category_code_level1",
    "category_code_level2",
]

# DAG Configuration
DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(hours=2),
    "start_date": pendulum.datetime(2024, 1, 1, tz="UTC"),
}

# Tune Configuration
TUNE_CONFIG = {
    "model_path": "model-checkpoints/hyperparameter-tuning/xgb_model",
    "num_trials": _int("TUNE_NUM_TRIALS", 1),  # Number of trials for hyperparameter search
    "max_epochs": _int("TUNE_MAX_EPOCHS", 1),  # Maximum epochs per trial
    "grace_period": _int("TUNE_GRACE_PERIOD", 1),  # Minimum epochs before pruning
    # Mỗi trial là một hàm gọi XGBoostTrainer.fit() (Train lồng trong Tune). Mặc định Tune giữ 1 CPU cho trial
    # trong lúc Train xin thêm CPU => dễ treo vì thiếu CPU. Trial chỉ điều phối nên không cần CPU.
    "trial_cpus": _float("TUNE_TRIAL_CPUS", 0),
    "max_concurrent_trials": _int("TUNE_MAX_CONCURRENT", 0),  # 0 = không giới hạn
    "mlflow_tracking_uri": os.getenv(
        "MLFLOW_TRACKING_URI", "http://mlflow_server:5000"
    ),
}

# Tune Search Space
TUNE_SEARCH_SPACE = {
    "max_depth": tune.randint(3, 5),
    "learning_rate": tune.loguniform(1e-4, 1e-1),
    "min_child_weight": tune.choice([1, 2, 3, 4, 5]),
    "subsample": tune.uniform(0.5, 1.0),
    "colsample_bytree": tune.uniform(0.5, 1.0),
    "gamma": tune.uniform(0, 1),
}

# Model Configuration
MODEL_NAME = "purchase_prediction_model"
# Chỉ gán alias "current" khi metric đạt ngưỡng; ngược lại version vẫn được đăng ký nhưng không được serve.
# Lưu ý: metric hiện là metric trên tập train (chưa có validation split) nên ngưỡng chỉ là chốt chặn thô.
MODEL_PROMOTION = {
    "metric": os.getenv("PROMOTION_METRIC", "train-auc"),
    "min_value": _float("PROMOTION_MIN_VALUE", 0.5),
}
MODEL_ALIAS = "current"


def cpu_demand(include_trial: bool = True) -> float:
    """Số CPU một trial cần CÙNG LÚC: trial (Tune) + actor điều phối (Train) + các worker (Train)."""
    demand = TRAINING_CONFIG["trainer_cpus"]
    demand += TRAINING_CONFIG["num_workers"] * TRAINING_CONFIG["resources_per_worker"]["CPU"]
    if include_trial:
        demand += TUNE_CONFIG["trial_cpus"]
    return demand


def check_cluster_capacity(include_trial: bool = True) -> None:
    """Báo lỗi ngay thay vì treo hàng giờ khi cluster không đủ CPU cho một trial.

    Train lồng trong Tune xin placement group sau khi trial đã giữ CPU của nó; thiếu CPU thì trial vẫn hiện
    RUNNING mãi (Tune chỉ thấy "1.0/2 CPUs") mà không có lỗi nào.
    """
    import ray

    # A Ray Jobs driver is a separate Python process. Querying cluster
    # resources before connecting can raise RaySystemError. Avoid relying on
    # ray.is_initialized() here: some provider/runtime combinations expose a
    # Ray module without that helper, while cluster_resources() is the actual
    # operation this function needs.
    try:
        resources = ray.cluster_resources()
    except Exception as first_error:
        try:
            ray.init(address="auto", logging_level="INFO")
            resources = ray.cluster_resources()
        except Exception as exc:
            raise RuntimeError(
                "Unable to connect this Ray Job driver to the existing Ray "
                "cluster. Verify that the job runs in the Ray cluster "
                "environment and that RAY_ADDRESS / cluster discovery is "
                "configured correctly."
            ) from exc

    total = float(resources.get("CPU", 0))
    need = cpu_demand(include_trial)
    if need > total:
        raise RuntimeError(
            f"Một trial cần {need:g} CPU cùng lúc (trial {TUNE_CONFIG['trial_cpus'] if include_trial else 0:g} + "
            f"trainer {TRAINING_CONFIG['trainer_cpus']:g} + {TRAINING_CONFIG['num_workers']} worker x "
            f"{TRAINING_CONFIG['resources_per_worker']['CPU']:g}) nhưng cluster Ray chỉ có {total:g} CPU. "
            "Giảm TRAIN_NUM_WORKERS/TRAIN_CPUS_PER_WORKER hoặc thêm worker cho cluster."
        )
