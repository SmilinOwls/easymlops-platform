from datetime import timedelta
from typing import Dict

import jinja2
from airflow.decorators import task
from airflow.models import Variable
from airflow.exceptions import AirflowException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from include.common.model_data import encode, fit_mappings, time_split
from include.common.scripts.sql_utils import load_sql_template
from include.config.tune_config import (
    CATEGORICAL_COLUMNS,
    FEATURE_COLUMNS,
    LABEL_COLUMN,
    LABEL_MINUTES,
    LEGACY_COLUMNS,
    TRAINING_CONFIG,
)
from loguru import logger

logger = logger.bind(name=__name__)


@task()
def load_training_data() -> Dict[str, Dict]:
    """
    Đọc feature và nhãn từ DWH, chia train/validation theo thời gian.

    Dữ liệu đi qua XCom và tham số của Ray job nên trả về theo cột (nhỏ hơn nhiều so với một dict mỗi dòng).
    `train` đã mã hóa; `valid` giữ giá trị gốc vì mỗi model có bảng mã hóa riêng.
    """
    try:
        postgres_hook = PostgresHook(postgres_conn_id="postgres_dwh")
        template = jinja2.Template(load_sql_template("queries/load_training_data.sql"))
        # Đặt Variable TRAINING_ROW_LIMIT khi dữ liệu lớn (0 = không giới hạn)
        row_limit = int(Variable.get("TRAINING_ROW_LIMIT", default_var="0"))
        query = template.render(
            feature_columns=FEATURE_COLUMNS + LEGACY_COLUMNS,
            label_column=LABEL_COLUMN,
            label_minutes=LABEL_MINUTES,
            row_limit=row_limit,
        )
        logger.debug(f"Generated SQL query: {query}")
        df = postgres_hook.get_pandas_df(query)

        train, valid = time_split(
            df, TRAINING_CONFIG["valid_fraction"], timedelta(minutes=LABEL_MINUTES)
        )
        for name, part in (("train", train), ("validation", valid)):
            positives = int(part[LABEL_COLUMN].sum())
            logger.info(f"{name}: {len(part)} rows, {positives} positives")
            if positives == 0 or positives == len(part):
                raise ValueError(
                    f"Tập {name} có {len(part)} dòng, {positives} mẫu dương: không đủ dữ liệu. "
                    "Chạy producer lâu hơn rồi thử lại."
                )

        mappings = fit_mappings(train, CATEGORICAL_COLUMNS)
        encoded = encode(train, FEATURE_COLUMNS, mappings)
        encoded[LABEL_COLUMN] = train[LABEL_COLUMN].astype(int)
        raw = valid[FEATURE_COLUMNS + LEGACY_COLUMNS + [LABEL_COLUMN]]
        return {
            "train": _columns(encoded),
            "valid": _columns(raw),
            "category_mappings": mappings,
        }
    except Exception as e:
        logger.error(f"Error in data loading process: {e}", exc_info=True)
        raise AirflowException(f"Failed to load training data: {e}")


def _columns(df) -> dict:
    # float32 giữ nhiều chữ số thừa khi đổi sang JSON
    return {
        c: [round(v, 4) if isinstance(v, float) else v for v in df[c].tolist()] for c in df.columns
    }
