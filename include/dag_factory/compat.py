"""Airflow 3.x imports, with Airflow 2.x fallbacks so the factory runs on both."""

from __future__ import annotations

try:  # Airflow 3 task SDK
    from airflow.sdk import DAG, TaskGroup  # noqa: F401

    AIRFLOW_3 = True
except ImportError:  # Airflow 2.x
    from airflow import DAG  # type: ignore # noqa: F401
    from airflow.utils.task_group import TaskGroup  # type: ignore # noqa: F401

    AIRFLOW_3 = False

try:
    from airflow.sdk import Asset  # Airflow 3
except ImportError:  # Airflow 2.4+ calls them Datasets
    try:
        from airflow.datasets import Dataset as Asset  # type: ignore # noqa: F401
    except ImportError:  # pragma: no cover
        Asset = None  # type: ignore
