from ray_provider.decorators import ray
from include.config.tune_config import RAY_TASK_CONFIG


def _train_xgboost_trial(
    config: dict,
    data_records: list,
    experiment_id: str,
    experiment_name: str,
) -> None:
    """Module-level Ray Tune trainable.

    Keep this function independent from the Airflow task's local scope. In
    particular, do not close over Airflow/Ray runtime Context objects,
    Filesystem instances, callbacks, or RunConfig objects: Tune serializes and
    copies trainable specifications while creating trials.
    """
    import mlflow
    import pandas as pd
    import ray
    from ray import train, tune
    from ray.train import CheckpointConfig, RunConfig, ScalingConfig
    from ray.train.xgboost import XGBoostTrainer

    from include.config.tune_config import (
        get_filesystem,
        TRAINING_CONFIG,
        XGBOOST_PARAMS,
        TUNE_CONFIG,
    )

    trial_id = tune.get_context().get_trial_id()
    trial_name = f"{experiment_name}_{trial_id}"

    # Rebuild trial-local data and runtime resources inside the worker.
    dataframe = pd.DataFrame(data_records)
    if dataframe.empty:
        raise ValueError("Ray Tune received an empty training dataset")

    dataset = ray.data.from_pandas(dataframe)
    filesystem = get_filesystem()

    # XGBoost accepts both eta and learning_rate as aliases. Keep one
    # canonical key so the sampled value cannot be shadowed by the base config.
    training_params = {**XGBOOST_PARAMS, **config}
    if "learning_rate" in config:
        training_params.pop("eta", None)

    trainer = XGBoostTrainer(
        run_config=RunConfig(
            storage_filesystem=filesystem,
            storage_path=TRAINING_CONFIG["model_path"],
            name=trial_name,
            checkpoint_config=CheckpointConfig(
                checkpoint_frequency=1,
                num_to_keep=1,
            ),
            failure_config=ray.train.FailureConfig(max_failures=3),
        ),
        scaling_config=ScalingConfig(
            num_workers=TRAINING_CONFIG["num_workers"],
            use_gpu=TRAINING_CONFIG["use_gpu"],
            resources_per_worker=TRAINING_CONFIG["resources_per_worker"],
        ),
        label_column="is_purchased",
        num_boost_round=TRAINING_CONFIG["num_boost_round"],
        params=training_params,
        datasets={"train": dataset},
    )

    result = trainer.fit()
    metrics = {
        "train_logloss": result.metrics.get("train-logloss", float("inf")),
        "train_error": result.metrics.get("train-error", float("inf")),
        "train_rmse": result.metrics.get("train-rmse", float("inf")),
        "train_mae": result.metrics.get("train-mae", float("inf")),
        "train_auc": result.metrics.get("train-auc", 0.0),
    }

    # Log one MLflow run per Tune trial. This replaces the duplicated
    # MLflowLoggerCallbacks previously attached to both Tune and Train.
    mlflow.set_tracking_uri(TUNE_CONFIG["mlflow_tracking_uri"])
    with mlflow.start_run(
        experiment_id=experiment_id,
        run_name=trial_name,
    ):
        mlflow.log_params({key: value for key, value in config.items()})
        mlflow.log_metrics(
            {
                key: value
                for key, value in metrics.items()
                if value is not None
            }
        )

    # Report only after the distributed XGBoost training finishes. ASHA
    # therefore cannot interrupt boosting rounds unless reporting is moved
    # into the training loop in a future change.
    train.report(metrics)


@ray.task(config=RAY_TASK_CONFIG)
def tune_hyperparameters(data: dict) -> dict:
    """Tune XGBoost hyperparameters using Ray Tune."""

    from datetime import datetime
    import os

    import mlflow
    from airflow.exceptions import AirflowException
    from include.config.tune_config import TUNE_CONFIG, TUNE_SEARCH_SPACE

    import ray
    from ray import tune
    from ray.tune.schedulers import ASHAScheduler
    from ray.tune.search.optuna import OptunaSearch

    try:
        records = data.get("data")
        if not records:
            raise ValueError("No training records were provided to Ray Tune")

        mlflow.set_tracking_uri(TUNE_CONFIG["mlflow_tracking_uri"])

        experiment_name = f"xgb_tune_{datetime.now().strftime('%Y%m%d%H%M%S')}"
        experiment = mlflow.get_experiment_by_name(experiment_name)
        if experiment is None or experiment.lifecycle_stage == "deleted":
            experiment_id = mlflow.create_experiment(experiment_name)
        else:
            experiment_id = experiment.experiment_id

        search_alg = OptunaSearch(
            metric="train_rmse",
            mode="min",
        )
        scheduler = ASHAScheduler(
            metric="train_rmse",
            mode="min",
            max_t=TUNE_CONFIG["max_epochs"],
            grace_period=TUNE_CONFIG["grace_period"],
        )

        # Pass only serializable input data and identifiers to Tune. The
        # ADLS/MinIO filesystem and Train RunConfig are constructed inside
        # each trial, never embedded in Tune's experiment specification.
        trainable = tune.with_parameters(
            _train_xgboost_trial,
            data_records=records,
            experiment_id=experiment_id,
            experiment_name=experiment_name,
        )

        tuner = tune.Tuner(
            trainable,
            param_space=TUNE_SEARCH_SPACE,
            tune_config=tune.TuneConfig(
                num_samples=TUNE_CONFIG["num_trials"],
                scheduler=scheduler,
                search_alg=search_alg,
            ),
            run_config=ray.air.RunConfig(
                name=experiment_name,
                storage_path=os.getenv("RAY_TUNE_LOCAL_STORAGE_PATH", "/tmp/ray_tune"),
                verbose=2,
            ),
        )

        results = tuner.fit()
        best_result = results.get_best_result(
            metric="train_rmse",
            mode="min",
            filter_nan_and_inf=True,
        )
        if best_result is None:
            raise RuntimeError(
                "Ray Tune completed without a valid trial result for train_rmse"
            )

        return {
            "best_config": best_result.config,
            "best_metrics": best_result.metrics,
        }

    except Exception as exc:
        raise AirflowException(f"Hyperparameter tuning failed: {exc}") from exc
