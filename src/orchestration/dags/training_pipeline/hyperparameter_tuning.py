from include.config.tune_config import RAY_TASK_CONFIG
from ray_provider.decorators import ray


@ray.task(config=RAY_TASK_CONFIG)
def tune_hyperparameters(data: dict) -> dict:
    """Tune XGBoost hyperparameters using Ray Tune"""

    from datetime import datetime

    import mlflow
    import pandas as pd
    import pyarrow.fs
    from airflow.exceptions import AirflowException
    from include.common.model_data import encode
    from include.config.tune_config import (
        check_cluster_capacity,
        FEATURE_COLUMNS,
        get_filesystem,
        LABEL_COLUMN,
        TRAINING_CONFIG,
        TUNE_CONFIG,
        TUNE_SEARCH_SPACE,
        XGBOOST_PARAMS,
    )

    import ray
    from ray import train, tune
    from ray.air.integrations.mlflow import MLflowLoggerCallback
    from ray.train import CheckpointConfig, RunConfig, ScalingConfig
    from ray.train.xgboost import XGBoostTrainer
    from ray.tune.schedulers import ASHAScheduler
    from ray.tune.search.optuna import OptunaSearch

    try:
        check_cluster_capacity(include_trial=True)  # lỗi sớm thay vì treo khi thiếu CPU

        # Set MLflow tracking URI
        mlflow.set_tracking_uri(TUNE_CONFIG["mlflow_tracking_uri"])

        # Create experiment if it doesn't exist or is deleted
        experiment_name = f"xgb_tune_{datetime.now().strftime('%Y%m%d%H%M%S')}"
        experiment = mlflow.get_experiment_by_name(experiment_name)
        if experiment is None or experiment.lifecycle_stage == "deleted":
            mlflow.create_experiment(experiment_name)
            experiment = mlflow.get_experiment_by_name(experiment_name)

        valid = pd.DataFrame(data["valid"])
        encoded = encode(valid, FEATURE_COLUMNS, data["category_mappings"])
        encoded[LABEL_COLUMN] = valid[LABEL_COLUMN]
        datasets = {
            "train": ray.data.from_pandas(pd.DataFrame(data["train"])),
            "valid": ray.data.from_pandas(encoded),
        }

        def train_xgboost(config):
            # Merge base XGBoost params with tuning config
            training_params = {**XGBOOST_PARAMS, **config}

            # Create trainer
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
                params=training_params,  # Use merged params
                datasets=datasets,
            )

            # Train model with current config
            results = trainer.fit()

            # Chọn tham số theo dữ liệu mới hơn tập train. Thiếu metric thì để lỗi, không thay bằng số giả.
            train.report(
                {
                    "valid_aucpr": results.metrics["valid-aucpr"],
                    "valid_auc": results.metrics["valid-auc"],
                    "train_aucpr": results.metrics["train-aucpr"],
                }
            )

        # Configure tuning
        search_alg = OptunaSearch(
            metric="valid_aucpr",
            mode="max",
        )

        scheduler = ASHAScheduler(
            metric="valid_aucpr",
            mode="max",
            max_t=TUNE_CONFIG["max_epochs"],
            grace_period=TUNE_CONFIG["grace_period"],
        )

        # MinIO configuration
        fs = get_filesystem()

        run_config = RunConfig(
            storage_filesystem=fs,
            storage_path=TRAINING_CONFIG["model_path"],
            name=experiment_name,
            callbacks=[
                MLflowLoggerCallback(
                    tracking_uri=TUNE_CONFIG["mlflow_tracking_uri"],
                    experiment_name=experiment_name,
                    save_artifact=False,
                )
            ],
            checkpoint_config=CheckpointConfig(
                checkpoint_frequency=0,  # chỉ lưu vòng cuối: mỗi checkpoint là một lần ghi object storage
                checkpoint_at_end=True,
                num_to_keep=1,
            ),
            failure_config=ray.train.FailureConfig(max_failures=3),
        )

        # Run tuning with updated API
        tuner = tune.run(
            tune.with_resources(train_xgboost, {"cpu": TUNE_CONFIG["trial_cpus"]}),
            max_concurrent_trials=TUNE_CONFIG["max_concurrent_trials"] or None,
            storage_filesystem=fs,
            storage_path=TUNE_CONFIG["model_path"],
            name=experiment_name,
            config=TUNE_SEARCH_SPACE,
            callbacks=[
                MLflowLoggerCallback(
                    tracking_uri=TUNE_CONFIG["mlflow_tracking_uri"],
                    experiment_name=experiment_name,
                    save_artifact=False,
                )
            ],
            num_samples=TUNE_CONFIG["num_trials"],
            scheduler=scheduler,
            search_alg=search_alg,
            verbose=2,
        )

        # Get best trial
        best_trial = tuner.get_best_trial("valid_aucpr", "max")

        return {
            "best_config": best_trial.config,
            "best_metrics": best_trial.last_result,
        }

    except Exception as e:
        raise AirflowException(f"Hyperparameter tuning failed: {e}")
