"""
Run locally:   PYTHONPATH=include pytest -q
Run in Docker: docker compose exec airflow-scheduler pytest -q /opt/airflow/tests

The first two tests guard every real config in pipelines/; the rest cover factory behaviour.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "include"))

from dag_factory.loader import load_pipeline_specs  # noqa: E402
from dag_factory.normalize import parse_chain  # noqa: E402
from dag_factory.validator import validate_spec  # noqa: E402

PIPELINES = ROOT / "pipelines"
SPECS = load_pipeline_specs(PIPELINES, env="dev")


# --------------------------------------------------------------------------- #
# Every real pipeline config
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("item", SPECS, ids=[s.dag_id for s in SPECS])
def test_config_is_valid(item):
    assert item.error is None, item.error
    assert validate_spec(item.spec) == []


@pytest.mark.parametrize("item", SPECS, ids=[s.dag_id for s in SPECS])
def test_config_builds_airflow_dag(item):
    pytest.importorskip("airflow")
    from dag_factory.builder import build_dag

    dag = build_dag(item.spec, item.source)
    assert dag.dag_id == item.dag_id
    assert dag.tasks, "DAG has no tasks"


def test_dag_ids_unique():
    ids = [s.dag_id for s in SPECS]
    assert len(ids) == len(set(ids))


# --------------------------------------------------------------------------- #
# Factory behaviour
# --------------------------------------------------------------------------- #


def spec(tasks, **extra):
    return {"dag": {"dag_id": "t", "start_date": "2026-01-01", "schedule": None}, "tasks": tasks, **extra}


def test_chain_parsing():
    assert parse_chain("a >> [b, c] >> d") == [("a", "b"), ("a", "c"), ("b", "d"), ("c", "d")]
    assert parse_chain("d << c") == [("c", "d")]


def test_unknown_dependency_reported():
    errors = validate_spec(spec({"a": {"type": "empty", "upstream": ["missing"]}}))
    assert any("unknown task or group 'missing'" in e for e in errors)


def test_cycle_detected():
    errors = validate_spec(spec({"a": {"type": "empty", "upstream": ["b"]}, "b": {"type": "empty", "upstream": ["a"]}}))
    assert any("cycle" in e.lower() for e in errors)


def test_missing_required_arg():
    errors = validate_spec(spec({"a": {"type": "bash"}}))
    assert errors == ["Task 'a': type 'bash' needs `bash_command`"]


def test_unknown_type():
    errors = validate_spec(spec({"a": {"type": "bashh", "bash_command": "x"}}))
    assert "unknown type 'bashh'" in errors[0]


def test_disabled_task_is_dropped_from_dependencies():
    from dag_factory.normalize import normalize

    p = normalize(spec({"a": {"type": "empty", "enabled": False}, "b": {"type": "empty", "upstream": ["a"]}}))
    assert list(p.tasks) == ["b"] and p.edges == []


def test_foreach_naming_and_placeholders():
    from dag_factory.normalize import normalize

    p = normalize(spec({
        "load": {
            "type": "bash",
            "foreach": {"items": [{"name": "orders", "size": 5}], "as": "t"},
            "bash_command": "load [[t.name]] size=[[t.size]]",
        }
    }))
    node = p.tasks["load__orders"]
    assert node.config["bash_command"] == "load orders size=5"


def test_env_override_and_env_vars(tmp_path, monkeypatch):
    monkeypatch.setenv("TARGET_SCHEMA", "analytics")
    (tmp_path / "p.json").write_text(json.dumps({
        "dag": {"dag_id": "p", "start_date": "2026-01-01", "schedule": "@daily"},
        "tasks": {"a": {"type": "bash", "bash_command": "use ${env:TARGET_SCHEMA} ${env:NOT_SET:fallback}"}},
        "overrides": {"prod": {"dag": {"schedule": "@hourly"}}},
    }))
    prod = load_pipeline_specs(tmp_path, env="prod")[0].spec
    dev = load_pipeline_specs(tmp_path, env="dev")[0].spec
    assert prod["dag"]["schedule"] == "@hourly" and dev["dag"]["schedule"] == "@daily"
    assert prod["tasks"]["a"]["bash_command"] == "use analytics fallback"


def test_broken_config_becomes_placeholder_dag(tmp_path):
    pytest.importorskip("airflow")
    from dag_factory.builder import generate_dags

    (tmp_path / "good.json").write_text(json.dumps(spec({"a": {"type": "empty"}}) | {"dag": {"dag_id": "good", "start_date": "2026-01-01"}}))
    (tmp_path / "bad.json").write_text("{ not json")
    dags = generate_dags(tmp_path, on_error="placeholder")
    assert "good" in dags
    assert "bad" in dags and "config-error" in dags["bad"].tags
    assert set(generate_dags(tmp_path, on_error="skip")) == {"good"}
    with pytest.raises(ValueError):
        generate_dags(tmp_path, on_error="raise")
