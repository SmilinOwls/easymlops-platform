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
    from include.common.model_data import encode, promotion_decision, score
    from include.config.tune_config import (
        check_cluster_capacity,
        FEATURE_COLUMNS,
        get_filesystem,
        LABEL_COLUMN,
        LABEL_MINUTES,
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

        dataset = ray.data.from_pandas(pd.DataFrame(data["train"]))
        valid = pd.DataFrame(data["valid"])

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
                checkpoint_frequency=0,  # chỉ lưu vòng cuối: mỗi checkpoint là một lần ghi object storage
                checkpoint_at_end=True,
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
            label_column=LABEL_COLUMN,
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
        mappings_path = "category_mappings.json"
        mlflow.log_dict(data["category_mappings"], mappings_path)

        client = MlflowClient(tracking_uri=TUNE_CONFIG["mlflow_tracking_uri"])
        client.update_model_version(
            name=MODEL_NAME, version=version,
            description=f"XGBoost: xác suất user mua sản phẩm trong {LABEL_MINUTES} phút tới",
        )

        label = valid[LABEL_COLUMN]
        candidate = score(
            trained_model, encode(valid, FEATURE_COLUMNS, data["category_mappings"]), label
        )

        def score_champion():
            """Chấm model đang giữ alias trên cùng tập validation. None nếu không so sánh được."""
            current = client.get_registered_model(MODEL_NAME).aliases.get(MODEL_ALIAS)
            if current is None:
                return None
            champion = mlflow.xgboost.load_model(f"models:/{MODEL_NAME}/{current}")
            names = champion.feature_names
            if not names or not set(names) <= set(valid.columns):
                logger.warning(f"Version {current} dùng feature không còn tồn tại: {names}")
                return None
            run_id = client.get_model_version(MODEL_NAME, current).run_id
            mappings = mlflow.artifacts.load_dict(f"runs:/{run_id}/category_mappings.json")
            return {**score(champion, encode(valid, names, mappings), label), "version": current}

        try:
            champion = score_champion()
            promoted, reason = promotion_decision(
                candidate, champion, int(label.sum()), MODEL_PROMOTION
            )
        except Exception as e:
            # Không biết model đang chạy tốt đến đâu thì không thay nó
            champion, promoted = None, False
            reason = f"không chấm được model đang chạy: {type(e).__name__}: {e}"[:500]

        metrics = {
            "valid_auc": candidate["auc"],
            "valid_aucpr": candidate["aucpr"],
            "valid_base_rate": float(label.mean()),
            "valid_positives": int(label.sum()),
            "train_auc": result.metrics["train-auc"],
            "train_aucpr": result.metrics["train-aucpr"],
        }
        if champion:
            metrics["champion_valid_auc"] = champion["auc"]
            metrics["champion_valid_aucpr"] = champion["aucpr"]
        mlflow.log_metrics(metrics)
        metrics["mlflow_run_id"] = mlflow_run_id

        # Không dùng transition_model_version_stage (deprecated)
        for key, value in {
            "training_date": datetime.now().strftime("%Y-%m-%d"),
            "metrics": json.dumps({"auc": candidate["auc"], "aucpr": candidate["aucpr"]}),
            "promotion": "promoted" if promoted else "rejected",
            "promotion_reason": reason,
        }.items():
            client.set_model_version_tag(MODEL_NAME, version, key, value)
        if promoted:
            client.set_registered_model_alias(MODEL_NAME, MODEL_ALIAS, version)
        logger.info(f"Version {version} {'promoted' if promoted else 'rejected'}: {reason}")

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
            "promotion_reason": reason,
            "mlflow_model_uri": f"models:/{MODEL_NAME}@{MODEL_ALIAS}" if promoted else None,
            "category_mappings_path": mappings_path,
        }

    except Exception as e:
        try:
            mlflow.end_run()  # noqa: E722
        except Exception:  # noqa: E722
            pass
        raise AirflowException(f"Final model training failed: {e}")
