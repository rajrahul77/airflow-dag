"""
Run locally:   python dagctl.py test        (or: pytest -q)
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


# --------------------------------------------------------------------------- #
# Friendlier syntax and error messages
# --------------------------------------------------------------------------- #


def test_string_shorthand_is_a_bash_task():
    from dag_factory.normalize import normalize

    p = normalize(spec({"hi": "echo hi"}))
    assert p.tasks["hi"].config == {"type": "bash", "bash_command": "echo hi"}


@pytest.mark.parametrize("cfg, expected", [
    ({"bash_command": "x"}, "bash"),
    ({"python_callable": "a.b"}, "python"),
    ({"sql": "SELECT 1", "conn_id": "db"}, "sql"),
    ({"trigger_dag_id": "other"}, "trigger_dag"),
    ({}, "empty"),
    ({"trigger_rule": "all_done", "upstream": []}, "empty"),
])
def test_type_is_inferred(cfg, expected):
    from dag_factory.normalize import normalize

    assert normalize(spec({"t": cfg})).tasks["t"].config["type"] == expected


def test_explicit_type_wins_over_inference():
    from dag_factory.normalize import normalize

    p = normalize(spec({"t": {"type": "branch", "python_callable": "a.b"}}))
    assert p.tasks["t"].config["type"] == "branch"


def test_unknown_keys_without_type_are_rejected():
    errors = validate_spec(spec({"t": {"something": 1}}))
    assert "cannot tell what kind of task" in errors[0]


def test_dependencies_as_single_string():
    from dag_factory.normalize import normalize

    p = normalize(spec({"a": {}, "b": {}, "c": {}}, dependencies="a >> b >> c"))
    assert p.edges == [("a", "b"), ("b", "c")]


@pytest.mark.parametrize("tasks, extra, expected", [
    ({"a": {"bash_comand": "x"}}, {}, "unknown key 'bash_comand'. Did you mean 'bash_command'?"),
    ({"a": {"type": "bassh", "bash_command": "x"}}, {}, "unknown type 'bassh'. Did you mean 'bash'?"),
    ({"a": {"bash_command": "x", "upsteam": ["b"]}, "b": {}}, {}, "unknown key 'upsteam'. Did you mean 'upstream'?"),
    ({"load": {}, "x": {"upstream": ["lod"]}}, {}, "Did you mean 'load'?"),
    ({"a": {"template": "shel"}}, {"task_templates": {"shell": {"type": "empty"}}}, "Did you mean 'shell'?"),
])
def test_did_you_mean_suggestions(tasks, extra, expected):
    errors = validate_spec(spec(tasks, **extra))
    assert any(expected in e for e in errors), errors


def test_dag_block_typos_and_airflow2_names():
    s = spec({"a": {}})
    s["dag"].update({"schedule_interval": "@daily", "tag": ["x"]})
    errors = validate_spec(s)
    assert any("schedule_interval" in e and "use `schedule`" in e for e in errors)
    assert any("dag.tag" in e and "Did you mean 'tags'?" in e for e in errors)


def test_start_date_comes_from_defaults():
    hello = next(s for s in SPECS if s.dag_id == "hello_world")
    assert hello.spec["dag"]["start_date"]


# --------------------------------------------------------------------------- #
# `new` starters: every template x format must validate (and build when Airflow is present)
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("template", ["basic", "etl"])
@pytest.mark.parametrize("fmt", ["conf", "yaml", "json"])
def test_new_starters_are_valid(tmp_path, template, fmt):
    import shutil

    from dag_factory.cli import main

    shutil.copy(PIPELINES / "_defaults.conf", tmp_path)
    name = f"{template}_{fmt}"
    assert main(["--config-dir", str(tmp_path), "new", name, "-t", template, "-f", fmt]) == 0
    item = load_pipeline_specs(tmp_path, env="dev")[0]
    assert item.error is None and item.dag_id == name
    assert validate_spec(item.spec) == []
    if _airflow_available():
        from dag_factory.builder import build_dag

        assert build_dag(item.spec, item.source).tasks


def test_new_refuses_bad_names_and_overwrites(tmp_path):
    from dag_factory.cli import main

    assert main(["--config-dir", str(tmp_path), "new", "My Pipeline"]) == 1
    assert main(["--config-dir", str(tmp_path), "new", "p1"]) == 0
    assert main(["--config-dir", str(tmp_path), "new", "p1", "-f", "yaml"]) == 1


def _airflow_available() -> bool:
    try:
        import airflow  # noqa: F401
    except ImportError:
        return False
    return True


def test_dagctl_finds_command_after_global_options():
    sys.path.insert(0, str(ROOT))
    import dagctl

    assert dagctl.find_command(["--config-dir", "x", "--env", "prod", "validate", "f.conf"]) == "validate"
    assert dagctl.find_command(["new", "abc"]) == "new"
    assert dagctl.find_command([]) is None


def test_package_leaves_out_secrets_logs_and_caches(tmp_path, monkeypatch):
    sys.path.insert(0, str(ROOT))
    import dagctl

    for rel in [".env", "logs/scheduler.log", "logs/.gitkeep", "include/x/__pycache__/a.pyc", "pipelines/p.conf",
                "start.sh", "dist/old.zip", ".git/config"]:
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text("x")
    monkeypatch.setattr(dagctl, "ROOT", tmp_path)
    names = {p.as_posix() for p in dagctl.package_files()}
    assert names == {"logs/.gitkeep", "pipelines/p.conf", "start.sh"}
