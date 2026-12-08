"""Builds real Airflow DAG objects from validated pipeline specs."""

from __future__ import annotations

import functools
import logging
import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pendulum

from dag_factory.compat import DAG, Asset, TaskGroup
from dag_factory.loader import PipelineSpec, load_pipeline_specs
from dag_factory.normalize import RESERVED_TASK_KEYS, ConfigError, Pipeline, TaskNode, normalize
from dag_factory.operators import resolve_operator
from dag_factory.utils import DURATION_KEYS, import_string, is_duration_string, parse_duration, slug
from dag_factory.validator import validate_spec

log = logging.getLogger(__name__)

# Task kwargs that hold a dotted path to a Python function.
CALLABLE_KEYS = {"python_callable", "response_check", "response_filter", "pre_execute", "post_execute"}
DAG_RESERVED = {"enabled", "timezone", "dag_id", "schedule", "start_date", "end_date", "default_args", "description"}


# --------------------------------------------------------------------------- #
# Entry point used by dags/config_driven_dags.py
# --------------------------------------------------------------------------- #


def generate_dags(config_dir: str | Path | None = None, env: str | None = None, on_error: str | None = None) -> dict:
    """Load every pipeline config and return {dag_id: DAG}.

    on_error (or env DAG_FACTORY_ON_ERROR):
        placeholder (default) - a broken config shows up in the UI as a DAG tagged 'config-error'
                                whose single task fails with the validation message
        skip                  - log the error and leave the DAG out
        raise                 - raise, so Airflow reports an import error (hides ALL generated DAGs)
    """
    on_error = (on_error or os.environ.get("DAG_FACTORY_ON_ERROR", "placeholder")).lower()
    dags: dict[str, Any] = {}
    sources: dict[str, Path] = {}

    for item in load_pipeline_specs(config_dir, env):
        error = item.error
        dag = None
        if not error:
            if (item.spec.get("dag") or {}).get("enabled", True) is False:
                log.info("dag_factory: %s is disabled (dag.enabled = false)", item.dag_id)
                continue
            if item.dag_id in dags:
                error = f"dag_id '{item.dag_id}' is already defined in {sources[item.dag_id]}"
            else:
                try:
                    dag = build_dag(item.spec, item.source)
                except ConfigError as exc:
                    error = "\n".join(f"- {e}" for e in exc.errors)
                except Exception as exc:  # noqa: BLE001  (operator TypeErrors, bad imports, ...)
                    error = f"- {type(exc).__name__}: {exc}"

        if error:
            message = f"Pipeline config {item.source} is invalid:\n{error}"
            log.error("dag_factory: %s", message)
            if on_error == "raise":
                raise ValueError(message)
            if on_error == "placeholder":
                placeholder_id = slug(item.dag_id) if item.dag_id not in dags else f"{slug(item.dag_id)}__duplicate"
                dags[placeholder_id] = _error_dag(placeholder_id, message)
            continue

        dags[dag.dag_id] = dag
        sources[dag.dag_id] = item.source
    return dags


# --------------------------------------------------------------------------- #
# DAG
# --------------------------------------------------------------------------- #


def build_dag(spec: dict, source: Path | str | None = None):
    errors = validate_spec(spec)
    if errors:
        raise ConfigError(errors)
    p = normalize(spec)
    tz = pendulum.timezone(p.dag.get("timezone", "UTC"))

    dag = DAG(**_dag_kwargs(p.dag, tz, source))
    groups = _build_groups(p, dag)

    built: dict[str, Any] = {}
    for name in _build_order(p):
        built[name] = _build_task(p.tasks[name], p, dag, groups, built, tz)

    for up, down in p.edges:
        ups, downs = _ref_objects(up, p, built, groups), _ref_objects(down, p, built, groups)
        for u in ups:
            u >> downs
    return dag


def _dag_kwargs(cfg: dict, tz, source) -> dict:
    kwargs: dict[str, Any] = {k: v for k, v in cfg.items() if k not in DAG_RESERVED}
    kwargs["dag_id"] = cfg["dag_id"]
    kwargs["schedule"] = _schedule(cfg.get("schedule"))
    kwargs.setdefault("catchup", False)

    default_args = _convert_kwargs(dict(cfg.get("default_args") or {}))
    for key in ("start_date", "end_date"):
        if key in default_args:
            default_args[key] = _datetime(default_args[key], tz)
        if cfg.get(key):
            kwargs[key] = _datetime(cfg[key], tz)
    kwargs["default_args"] = default_args

    if "dagrun_timeout" in kwargs:
        kwargs["dagrun_timeout"] = parse_duration(kwargs["dagrun_timeout"])
    for key in [k for k in kwargs if k.endswith("_callback")]:
        kwargs[key] = _callables(kwargs[key])

    description = cfg.get("description")
    if description:
        kwargs["description"] = description
    doc = [f"### {cfg['dag_id']}", description or "", ""]
    if source:
        doc.append(f"Generated by **dag_factory** from `{Path(source).name}`. Edit that file, not Python code.")
    kwargs.setdefault("doc_md", "\n".join(doc))
    return kwargs


def _schedule(value):
    if value is None or (isinstance(value, str) and value.strip().lower() in {"none", "null", ""}):
        return None
    if isinstance(value, (int, float)):
        return timedelta(seconds=value)
    if isinstance(value, dict):  # data-aware scheduling: { assets = [...], mode = any|all }
        assets = [Asset(uri) for uri in value["assets"]]
        if value.get("mode", "all") == "any":
            return functools.reduce(lambda a, b: a | b, assets)
        return assets
    if isinstance(value, str) and not value.startswith("@") and is_duration_string(value):
        return parse_duration(value)
    return value  # cron or preset


def _datetime(value, tz):
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=tz)
    parsed = datetime.fromisoformat(str(value))
    return pendulum.instance(parsed if parsed.tzinfo else parsed.replace(tzinfo=tz))


# --------------------------------------------------------------------------- #
# Task groups
# --------------------------------------------------------------------------- #


def _build_groups(p: Pipeline, dag) -> dict[str, Any]:
    built: dict[str, Any] = {}

    def make(name: str):
        if name in built:
            return built[name]
        cfg = dict(p.groups[name])
        parent_name = cfg.pop("parent", None)
        parent = make(parent_name) if parent_name else None
        if "default_args" in cfg:
            cfg["default_args"] = _convert_kwargs(dict(cfg["default_args"]))
        kwargs = {"group_id": name, "dag": dag, **cfg}
        if parent is not None:
            kwargs["parent_group"] = parent
        built[name] = TaskGroup(**kwargs)
        return built[name]

    for gname in p.groups:
        make(gname)
    return built


# --------------------------------------------------------------------------- #
# Tasks
# --------------------------------------------------------------------------- #


def _build_order(p: Pipeline) -> list[str]:
    """Tasks that map over another task's XCom must be built after it."""
    order, done = [], set()

    def visit(name, trail=()):
        if name in done:
            return
        for value in (p.tasks[name].config.get("expand") or {}).values():
            if isinstance(value, str) and value.startswith("xcom:"):
                visit(value[5:], trail + (name,))
        done.add(name)
        order.append(name)

    for name in p.tasks:
        visit(name)
    return order


def _build_task(node: TaskNode, p: Pipeline, dag, groups: dict, built: dict, tz):
    cfg = node.config
    op_cls = resolve_operator(cfg.get("type"), cfg.get("operator"), p.operator_aliases)
    kwargs = _convert_kwargs({k: v for k, v in cfg.items() if k not in RESERVED_TASK_KEYS})
    for key in ("start_date", "end_date"):
        if key in kwargs:
            kwargs[key] = _datetime(kwargs[key], tz)
    if cfg.get("description"):
        kwargs.setdefault("doc_md", cfg["description"])

    common = {"task_id": node.name, "dag": dag}
    if cfg.get("group"):
        common["task_group"] = groups[cfg["group"]]

    expand = cfg.get("expand")
    if expand:
        mapped = {}
        for key, value in expand.items():
            if isinstance(value, str) and value.startswith("xcom:"):
                mapped[key] = built[value[5:]].output
            else:
                mapped[key] = value
        return op_cls.partial(**common, **kwargs).expand(**mapped)
    return op_cls(**common, **kwargs)


def _convert_kwargs(kwargs: dict) -> dict:
    """Turn config-friendly values into the Python objects operators expect."""
    out = {}
    for key, value in kwargs.items():
        if key in DURATION_KEYS and value is not None:
            value = parse_duration(value)
        elif key in CALLABLE_KEYS or key.endswith("_callback"):
            value = _callables(value)
        elif key in {"outlets", "inlets"}:
            value = [Asset(v) if isinstance(v, str) else v for v in (value if isinstance(value, list) else [value])]
        elif isinstance(value, str) and value.startswith("import:"):
            value = import_string(value[len("import:"):])
        out[key] = value
    return out


def _callables(value):
    if isinstance(value, list):
        return [_callables(v) for v in value]
    if isinstance(value, str):
        return import_string(value[len("import:"):] if value.startswith("import:") else value)
    return value


def _ref_objects(ref: str, p: Pipeline, built: dict, groups: dict) -> list:
    if ref in built:
        return [built[ref]]
    if ref in groups:
        return [groups[ref]]
    return [built[name] for name in p.foreach_bases[ref]]


# --------------------------------------------------------------------------- #
# Placeholder DAG for broken configs
# --------------------------------------------------------------------------- #


def _raise_config_error(message: str):
    raise ValueError(message)


def _error_dag(dag_id: str, message: str):
    from dag_factory.operators import resolve_operator as _resolve

    dag = DAG(
        dag_id=dag_id,
        schedule=None,
        start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
        catchup=False,
        tags=["dag-factory", "config-error"],
        description="CONFIG ERROR: " + (message.splitlines()[1:2] or message.splitlines())[0].lstrip("- ")[:180],
        doc_md=f"## Config error\n\n```\n{message}\n```\n\nFix the config file; this DAG is replaced automatically on the next parse.",
    )
    _resolve("python", None)(
        task_id="config_error",
        python_callable=_raise_config_error,
        op_kwargs={"message": message},
        dag=dag,
    )
    return dag
