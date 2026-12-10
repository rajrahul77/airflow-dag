"""
dag_factory — build Airflow DAGs from HOCON / JSON / YAML pipeline configs.

Public entry points:
    load_pipeline_specs(config_dir)  -> list of (source_file, dag_spec) pairs, no Airflow needed
    validate_spec(spec)              -> list of human-readable error strings, no Airflow needed
    build_dag(spec, source)          -> airflow DAG object
    generate_dags(config_dir)        -> {dag_id: DAG}, used by dags/config_driven_dags.py
"""

from dag_factory.loader import load_pipeline_specs, PipelineSpec  # noqa: F401
from dag_factory.validator import validate_spec  # noqa: F401

__version__ = "1.1.0"


def build_dag(spec, source=None):
    from dag_factory.builder import build_dag as _build

    return _build(spec, source)


def generate_dags(config_dir=None, env=None, on_error=None):
    from dag_factory.builder import generate_dags as _generate

    return _generate(config_dir=config_dir, env=env, on_error=on_error)
