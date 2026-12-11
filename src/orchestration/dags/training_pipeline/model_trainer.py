from include.config.tune_config import RAY_TASK_CONFIG
from ray_provider.decorators import ray


@ray.task(config=RAY_TASK_CONFIG)
def train_final_model(data: dict, best_params: dict) -> dict:
    """Train final model with best parameters"""

    import json
    from datetime import datetime

    import mlflow
    import pandas as pd
    import pyarrow.fs
    from airflow.exceptions import AirflowException
    from include.config.tune_config import (
        check_cluster_capacity,
        get_filesystem,
        MODEL_ALIAS,
        MODEL_NAME,
        MODEL_PROMOTION,
        TRAINING_CONFIG,
        TUNE_CONFIG,
        TUNE_SEARCH_SPACE,
        XGBOOST_PARAMS,
    )
    from loguru import logger
    from mlflow.tracking.client import MlflowClient

    import ray
    from ray.air.integrations.mlflow import MLflowLoggerCallback
    from ray.train import CheckpointConfig, RunConfig, ScalingConfig
    from ray.train.xgboost import XGBoostTrainer

    logger = logger.bind(name=__name__)

    try:
        check_cluster_capacity(include_trial=False)  # không có trial Tune bao ngoài

        mlflow.set_tracking_uri(TUNE_CONFIG["mlflow_tracking_uri"])

        experiment_name = f"xgb_final_model_{datetime.now().strftime('%Y%m%d%H%M%S')}"
        experiment = mlflow.get_experiment_by_name(experiment_name)
        if experiment is None or experiment.lifecycle_stage == "deleted":
            mlflow.create_experiment(experiment_name)

        # Merge base XGBoost params with best params
        if not best_params or "best_config" not in best_params:
            tuning_params = {
                k: v.sample() if hasattr(v, "sample") else v
                for k, v in TUNE_SEARCH_SPACE.items()
            }
        else:
            tuning_params = best_params["best_config"]

        for k, v in tuning_params.items():
            if hasattr(v, "sample"):
                tuning_params[k] = v.sample()

        model_params = {**XGBOOST_PARAMS, **tuning_params}

        df = pd.DataFrame(data["data"])
        dataset = ray.data.from_pandas(df)

        fs = get_filesystem()

        experiment = mlflow.set_experiment(experiment_name)
        mlflow_run = mlflow.start_run(experiment_id=experiment.experiment_id)
        logger.info(f"Started MLflow run with ID: {mlflow_run.info.run_id}")

        run_config = RunConfig(
            storage_filesystem=fs,
            storage_path=TRAINING_CONFIG["model_path"],
            name=experiment_name,
            callbacks=[
                MLflowLoggerCallback(
                    tracking_uri=TUNE_CONFIG["mlflow_tracking_uri"],
                    experiment_name=experiment_name,
                    save_artifact=True,
                )
            ],
            checkpoint_config=CheckpointConfig(
                checkpoint_frequency=1,
                num_to_keep=1,
            ),
            failure_config=ray.train.FailureConfig(max_failures=3),
        )

        trainer = XGBoostTrainer(
            run_config=run_config,
            scaling_config=ScalingConfig(
                num_workers=TRAINING_CONFIG["num_workers"],
                use_gpu=TRAINING_CONFIG["use_gpu"],
                resources_per_worker=TRAINING_CONFIG["resources_per_worker"],
                trainer_resources={"CPU": TRAINING_CONFIG["trainer_cpus"]},
            ),
            label_column="is_purchased",
            num_boost_round=TRAINING_CONFIG["num_boost_round"],
            params=model_params,
            datasets={"train": dataset},
        )

        result = trainer.fit()
        mlflow_run_id = mlflow_run.info.run_id

        # Load model từ checkpoint rồi log + đăng ký MỘT lần
        # (trước đây vừa log_model(registered_model_name=...) vừa create_model_version
        #  => mỗi lần train sinh 2 version, alias trỏ vào bản thứ hai)
        try:
            checkpoint = result.checkpoint
            logger.info(f"Loading model from checkpoint at: {checkpoint.path}")
            fs = get_filesystem()
            with fs.open_input_stream(f"{checkpoint.path}/model.ubj") as f:
                model_bytes = f.read()

            import xgboost as xgb

            trained_model = xgb.Booster()
            trained_model.load_model(bytearray(model_bytes))

            model_info = mlflow.xgboost.log_model(
                xgb_model=trained_model,
                artifact_path="model",
                registered_model_name=MODEL_NAME,
            )
            version = str(model_info.registered_model_version)
            logger.info(f"Model registered as version {version}")
        except Exception as e:
            logger.error(f"Error loading/logging model: {e}")
            raise

        # category mappings phải được log trước khi kết thúc run
        mappings_path = None
        if "category_mappings" in data:
            mappings_path = "category_mappings.json"
            mlflow.log_dict(data["category_mappings"], mappings_path)

        metrics = {
            "train_rmse": result.metrics.get("train-rmse", float("inf")),
            "train_logloss": result.metrics.get("train-logloss", float("inf")),
            "train_error": result.metrics.get("train-error", float("inf")),
            "train_auc": result.metrics.get("train-auc", 0.0),
            "train_mae": result.metrics.get("train-mae", float("inf")),
            "mlflow_run_id": mlflow_run_id,
        }

        # Gắn tag + (có điều kiện) alias. Không dùng transition_model_version_stage (deprecated).
        client = MlflowClient(tracking_uri=TUNE_CONFIG["mlflow_tracking_uri"])
        client.update_model_version(
            name=MODEL_NAME, version=version,
            description="XGBoost model for purchase prediction",
        )
        client.set_model_version_tag(
            MODEL_NAME, version, "training_date", datetime.now().strftime("%Y-%m-%d")
        )
        client.set_model_version_tag(
            MODEL_NAME, version, "metrics",
            json.dumps({"rmse": metrics["train_rmse"], "auc": metrics["train_auc"]}),
        )

        gate_value = result.metrics.get(MODEL_PROMOTION["metric"])
        promoted = gate_value is not None and gate_value >= MODEL_PROMOTION["min_value"]
        if promoted:
            client.set_registered_model_alias(MODEL_NAME, MODEL_ALIAS, version)
            client.set_model_version_tag(MODEL_NAME, version, "promotion", "promoted")
            logger.info(f"Version {version} -> alias '{MODEL_ALIAS}'")
        else:
            client.set_model_version_tag(MODEL_NAME, version, "promotion", "rejected")
            logger.warning(
                f"Version {version} KHÔNG được promote: {MODEL_PROMOTION['metric']}="
                f"{gate_value} < {MODEL_PROMOTION['min_value']}"
            )

        try:
            mlflow.end_run()
        except Exception:  # noqa: E722
            pass

        return {
            "metrics": metrics,
            "checkpoint_path": result.checkpoint.path,
            "best_params": best_params or {"best_config": model_params},
            "model_version": version,
            "promoted": promoted,
            "mlflow_model_uri": f"models:/{MODEL_NAME}@{MODEL_ALIAS}" if promoted else None,
            "category_mappings_path": mappings_path,
        }

    except Exception as e:
        try:
            mlflow.end_run()  # noqa: E722
        except Exception:  # noqa: E722
            pass
        raise AirflowException(f"Final model training failed: {e}")
