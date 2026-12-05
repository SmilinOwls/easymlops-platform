"""Stub airflow/loguru/psycopg2/... để test logic thuần trong môi trường không cài Airflow."""
import os
import sys
import types

ROOT = os.path.join(os.path.dirname(__file__), "..", "..", "app", "src", "orchestration")
for p in (ROOT, os.path.join(ROOT, "dags")):
    if p not in sys.path:
        sys.path.insert(0, p)


def _mod(name, **attrs):
    m = types.ModuleType(name)
    m.__dict__.update(attrs)
    sys.modules[name] = m
    return m


class _Logger:
    def bind(self, **_):
        return self

    def __getattr__(self, _):
        return lambda *a, **k: None


class AirflowException(Exception):
    pass


class AirflowSkipException(Exception):
    pass


def _task(*args, **kwargs):
    if args and callable(args[0]):
        return args[0]
    return lambda f: f


_task.sensor = _task


class Variable:
    store = {}

    @classmethod
    def get(cls, key, default_var=None):
        return cls.store.get(key, default_var)


def install():
    _mod("loguru", logger=_Logger())
    _mod("airflow")
    _mod("airflow.decorators", task=_task, dag=lambda **k: (lambda f: f))
    _mod("airflow.exceptions", AirflowException=AirflowException, AirflowSkipException=AirflowSkipException)
    _mod("airflow.models", Variable=Variable)
    _mod("airflow.providers")
    _mod("airflow.providers.postgres")
    _mod("airflow.providers.postgres.hooks")
    _mod("airflow.providers.postgres.hooks.postgres", PostgresHook=object)
    _mod("psycopg2")
    _mod("psycopg2.extras", execute_values=lambda *a, **k: None)
    if "jinja2" not in sys.modules:
        try:
            import jinja2  # noqa: F401
        except ImportError:
            _mod("jinja2")
    _mod("include.common.scripts.sql_utils", load_sql_template=lambda f: "")  # file gốc không đổi
    _mod("include.common.scripts.monitoring", PipelineMonitoring=type("P", (), {"log_metrics": staticmethod(lambda m: None)}))


install()
