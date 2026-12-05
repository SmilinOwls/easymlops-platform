import logging
import re
from typing import Any

import pandas as pd
from psycopg2.extras import execute_values

from airflow.exceptions import AirflowException
from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)

_INDEX_RE = re.compile(r"CREATE (UNIQUE )?INDEX (?!IF NOT EXISTS)", re.IGNORECASE)


def make_index_idempotent(sql: str) -> str:
    """CREATE [UNIQUE] INDEX -> CREATE [UNIQUE] INDEX IF NOT EXISTS (hàm cũ bỏ sót UNIQUE)."""
    return _INDEX_RE.sub(lambda m: f"CREATE {m.group(1) or ''}INDEX IF NOT EXISTS ", sql)


def create_schema_and_table(
    postgres_hook: PostgresHook, schema_class: Any, table_name: str
) -> None:
    """Create table, migrations and indexes based on schema definition"""
    try:
        columns = [f"{col} {dtype}" for col, dtype in schema_class.table_schema.items()]
        postgres_hook.run(
            f"CREATE TABLE IF NOT EXISTS {table_name} (\n    {', '.join(columns)}\n);"
        )

        for migration_sql in getattr(schema_class, "migrations", []):
            postgres_hook.run(migration_sql)

        for index_sql in schema_class.indexes:
            postgres_hook.run(make_index_idempotent(index_sql))

    except Exception as e:
        raise AirflowException(f"Failed to create schema and table: {str(e)}")


def batch_insert_data(
    postgres_hook: PostgresHook, df: pd.DataFrame, table_name: str
) -> None:
    """Insert data in batches (idempotent nhờ ON CONFLICT DO NOTHING)"""
    conn = cur = None
    try:
        df = df.astype(object)
        df = df.where(pd.notnull(df), None)

        conn = postgres_hook.get_conn()
        cur = conn.cursor()

        columns = df.columns.tolist()
        values = df.to_records(index=False).tolist()

        insert_query = f"""
            INSERT INTO {table_name} ({','.join(columns)})
            VALUES %s
            ON CONFLICT DO NOTHING;
        """
        execute_values(cur, insert_query, values, page_size=1000)
        conn.commit()

    except Exception as e:
        if conn is not None:
            conn.rollback()
        raise AirflowException(f"Failed to insert data: {str(e)}")
    finally:
        if cur is not None:
            cur.close()
