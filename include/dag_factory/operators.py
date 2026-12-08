"""
Maps the short `type = ...` names used in pipeline configs to Airflow operator classes.

Each type lists candidate import paths; the first one that imports wins, which keeps
configs working across Airflow 3 (providers.standard) and Airflow 2 (airflow.operators).

Add your own short names without touching code, in pipelines/_defaults.conf:

    operator_aliases {
      spark_submit = "airflow.providers.apache.spark.operators.spark_submit.SparkSubmitOperator"
    }

Or skip aliases entirely and give the full class path on a task:  operator = "pkg.module.MyOperator"
"""

from __future__ import annotations

from typing import Iterable

from dag_factory.utils import import_string

STD = "airflow.providers.standard"

BUILTIN_TYPES: dict[str, list[str]] = {
    # control flow
    "empty": [f"{STD}.operators.empty.EmptyOperator", "airflow.operators.empty.EmptyOperator"],
    "branch": [f"{STD}.operators.python.BranchPythonOperator", "airflow.operators.python.BranchPythonOperator"],
    "short_circuit": [f"{STD}.operators.python.ShortCircuitOperator", "airflow.operators.python.ShortCircuitOperator"],
    "trigger_dag": [
        f"{STD}.operators.trigger_dagrun.TriggerDagRunOperator",
        "airflow.operators.trigger_dagrun.TriggerDagRunOperator",
    ],
    # compute
    "bash": [f"{STD}.operators.bash.BashOperator", "airflow.operators.bash.BashOperator"],
    "python": [f"{STD}.operators.python.PythonOperator", "airflow.operators.python.PythonOperator"],
    "sql": ["airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator"],
    "sql_check": ["airflow.providers.common.sql.operators.sql.SQLCheckOperator"],
    "http": ["airflow.providers.http.operators.http.HttpOperator", "airflow.providers.http.operators.http.SimpleHttpOperator"],
    # sensors
    "file_sensor": [f"{STD}.sensors.filesystem.FileSensor", "airflow.sensors.filesystem.FileSensor"],
    "external_task_sensor": [
        f"{STD}.sensors.external_task.ExternalTaskSensor",
        "airflow.sensors.external_task.ExternalTaskSensor",
    ],
    "sql_sensor": ["airflow.providers.common.sql.sensors.sql.SqlSensor"],
    "http_sensor": ["airflow.providers.http.sensors.http.HttpSensor"],
    "time_delta_sensor": [f"{STD}.sensors.time_delta.TimeDeltaSensor", "airflow.sensors.time_delta.TimeDeltaSensor"],
}

_cache: dict[str, type] = {}


def known_types(extra_aliases: dict | None = None) -> set[str]:
    return set(BUILTIN_TYPES) | set((extra_aliases or {}).keys())


def resolve_operator(task_type: str | None, operator_path: str | None, aliases: dict | None = None) -> type:
    """Return the operator class for a task config."""
    if operator_path:
        return _import_first([operator_path], label=operator_path)
    aliases = aliases or {}
    if task_type in aliases:
        target = aliases[task_type]
        return _import_first([target] if isinstance(target, str) else list(target), label=task_type)
    if task_type in BUILTIN_TYPES:
        return _import_first(BUILTIN_TYPES[task_type], label=task_type)
    raise ValueError(
        f"Unknown task type '{task_type}'. Use one of {sorted(known_types(aliases))}, "
        f"add it under operator_aliases in _defaults, or set operator = \"full.path.ToOperator\""
    )


def _import_first(paths: Iterable[str], label: str) -> type:
    errors = []
    for path in paths:
        if path in _cache:
            return _cache[path]
        try:
            cls = import_string(path)
            _cache[path] = cls
            return cls
        except ImportError as exc:
            errors.append(f"{path}: {exc}")
    raise ImportError(
        f"Operator for '{label}' is not installed. Tried: " + "; ".join(errors) + ". Add the provider package to requirements.txt and rebuild the image."
    )
