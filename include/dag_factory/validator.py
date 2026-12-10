"""
Static checks on a pipeline spec. No Airflow import, so it runs in CI:

    python -m dag_factory.cli validate pipelines/

Returns plain-English error strings; an empty list means the config is valid.
"""

from __future__ import annotations

import re
from datetime import datetime

from dag_factory.normalize import RESERVED_TASK_KEYS, TYPE_INFERENCE, ConfigError, Pipeline, normalize
from dag_factory.operators import BUILTIN_TYPES, known_types
from dag_factory.utils import DURATION_KEYS, did_you_mean, is_duration_string

DAG_ID_RE = re.compile(r"^[A-Za-z0-9_.\-]+$")
CRON_RE = re.compile(r"^(\S+\s+){4}\S+$")
PRESETS = {"@once", "@continuous", "@hourly", "@daily", "@weekly", "@monthly", "@quarterly", "@yearly", "@annually"}

# Minimum arguments per built-in type - catches typos before Airflow does.
REQUIRED_ARGS = {
    "bash": ["bash_command"],
    "python": ["python_callable"],
    "branch": ["python_callable"],
    "short_circuit": ["python_callable"],
    "sql": ["sql"],
    "sql_check": ["sql"],
    "trigger_dag": ["trigger_dag_id"],
    "file_sensor": ["filepath"],
    "external_task_sensor": ["external_dag_id"],
    "sql_sensor": ["conn_id", "sql"],
}


# Keys accepted in the `dag { }` block (the factory's own keys + Airflow DAG arguments).
KNOWN_DAG_KEYS = {
    "dag_id", "description", "schedule", "start_date", "end_date", "timezone", "enabled",
    "default_args", "params", "tags", "catchup", "max_active_runs", "max_active_tasks",
    "dagrun_timeout", "doc_md", "on_success_callback", "on_failure_callback", "access_control",
    "is_paused_upon_creation", "render_template_as_native_obj", "template_searchpath",
    "user_defined_macros", "user_defined_filters", "jinja_environment_kwargs", "owner_links",
    "auto_register", "fail_fast", "dag_display_name", "max_consecutive_failed_dag_runs",
    "template_undefined", "deadline", "disable_bundle_versioning",
}
# Old or common names with a specific hint.
DAG_KEY_HINTS = {
    "schedule_interval": "use `schedule` (schedule_interval was removed in Airflow 3)",
    "timetable": "use `schedule`",
    "concurrency": "use `max_active_tasks`",
    "id": "use `dag_id`",
    "name": "use `dag_id`",
    "owner": "put it in `default_args { owner = ... }`",
    "retries": "put it in `default_args { retries = ... }`",
    "tasks": "`tasks { }` goes at the top level of the file, not inside `dag { }`",
}
# Keys that, when misspelled on a task, would otherwise reach the operator as a confusing TypeError.
TYPO_TARGETS = RESERVED_TASK_KEYS | {k for k, _ in TYPE_INFERENCE} | {"op_kwargs", "op_args", "trigger_rule", "retries"}


def validate_spec(spec: dict) -> list[str]:
    errors: list[str] = []
    try:
        pipeline = normalize(spec)
    except ConfigError as exc:
        return list(exc.errors)

    errors.extend(pipeline.ref_errors)
    errors.extend(_check_dag_block(pipeline.dag))
    errors.extend(_check_tasks(pipeline))
    errors.extend(_check_cycles(pipeline))
    return errors


def _check_dag_block(dag: dict) -> list[str]:
    errs = []
    for key in dag:
        if key in DAG_KEY_HINTS:
            errs.append(f"dag.{key}: {DAG_KEY_HINTS[key]}")
        elif key not in KNOWN_DAG_KEYS:
            errs.append(f"dag.{key} is not a DAG setting" + (did_you_mean(key, KNOWN_DAG_KEYS) or
                        ". Check the spelling, or move task settings into `tasks { }`"))

    dag_id = str(dag.get("dag_id", ""))
    if not DAG_ID_RE.match(dag_id):
        errs.append(f"dag.dag_id '{dag_id}' may only contain letters, digits, '_', '.' and '-'")

    schedule = dag.get("schedule")
    if isinstance(schedule, str) and schedule.lower() not in {"none", "null", ""}:
        if not (schedule in PRESETS or CRON_RE.match(schedule) or is_duration_string(schedule)):
            errs.append(f"dag.schedule '{schedule}' is not a cron expression, preset (@daily ...) or duration ('30m')")
    elif isinstance(schedule, dict):
        if not schedule.get("assets"):
            errs.append("dag.schedule as an object needs `assets = [\"uri\", ...]`")
    elif schedule is not None and not isinstance(schedule, (str, int, float)):
        errs.append(f"dag.schedule has unsupported type {type(schedule).__name__}")

    for key in ("start_date", "end_date"):
        if key in dag and dag[key] is not None:
            try:
                datetime.fromisoformat(str(dag[key]))
            except ValueError:
                errs.append(f"dag.{key} '{dag[key]}' must be an ISO date like 2026-01-01 or 2026-01-01T06:00:00")
    if "start_date" not in dag and "start_date" not in (dag.get("default_args") or {}):
        errs.append("dag.start_date is required (e.g. start_date = \"2026-01-01\"), or set it once in pipelines/_defaults.conf")

    for key, value in (dag.get("default_args") or {}).items():
        if key in DURATION_KEYS and isinstance(value, str) and not is_duration_string(value):
            errs.append(f"dag.default_args.{key} '{value}' is not a duration like '5m'")
    return errs


def _check_tasks(p: Pipeline) -> list[str]:
    errs = []
    types = known_types(p.operator_aliases)
    for node in p.tasks.values():
        cfg = node.config
        where = f"Task '{node.name}'"
        task_type, operator = cfg.get("type"), cfg.get("operator")
        if not task_type and not operator:
            typo = next((f"{where}: unknown key '{k}'{close}" for k in cfg
                         if (close := did_you_mean(k, [key for key, _ in TYPE_INFERENCE], cutoff=0.75))), None)
            errs.append(typo or (
                f"{where}: cannot tell what kind of task this is. Add `type = bash|python|sql|...`, "
                f"or a key like bash_command / python_callable. Run `python dagctl.py types` for the list"
            ))
            continue
        if task_type and not operator and task_type not in types:
            errs.append(f"{where}: unknown type '{task_type}'" + (did_you_mean(task_type, types) or
                        f". Known types: {', '.join(sorted(types))}"))
            continue
        if task_type in BUILTIN_TYPES and not operator:
            for key in cfg:
                if key in TYPO_TARGETS:
                    continue
                close = did_you_mean(key, TYPO_TARGETS, cutoff=0.8)
                if close:
                    errs.append(f"{where}: unknown key '{key}'{close}")
        for arg in REQUIRED_ARGS.get(task_type, []):
            in_expand = arg in (cfg.get("expand") or {})
            if arg not in cfg and not in_expand:
                errs.append(f"{where}: type '{task_type}' needs `{arg}`")
        for key in DURATION_KEYS:
            if key in cfg and isinstance(cfg[key], str) and not is_duration_string(cfg[key]):
                errs.append(f"{where}: {key} '{cfg[key]}' is not a duration like '5m'")

        expand = cfg.get("expand")
        if expand is not None:
            if not isinstance(expand, dict) or not expand:
                errs.append(f"{where}: expand must be an object like {{ op_kwargs = [...] }}")
            else:
                for key, value in expand.items():
                    if isinstance(value, str) and value.startswith("xcom:"):
                        ref = value[5:]
                        if ref not in p.tasks:
                            errs.append(f"{where}: expand.{key} reads XCom from unknown task '{ref}'" + did_you_mean(ref, p.tasks))
                    elif not isinstance(value, list):
                        errs.append(f"{where}: expand.{key} must be a list or \"xcom:<task>\"")
    return errs


def _check_cycles(p: Pipeline) -> list[str]:
    graph: dict[str, set[str]] = {name: set() for name in p.tasks}
    for up, down in p.edges:
        if not (p.ref_exists(up) and p.ref_exists(down)):
            continue  # already reported as an unknown reference
        for u in p.resolve_ref(up):
            for d in p.resolve_ref(down):
                if u == d:
                    return [f"Task '{u}' depends on itself (via {up} >> {down})"]
                graph[u].add(d)
    # XCom-mapped tasks implicitly depend on their source.
    for node in p.tasks.values():
        for value in (node.config.get("expand") or {}).values():
            if isinstance(value, str) and value.startswith("xcom:") and value[5:] in graph:
                graph[value[5:]].add(node.name)

    WHITE, GREY, BLACK = 0, 1, 2
    colour = {n: WHITE for n in graph}
    stack: list[str] = []

    def visit(n: str) -> list[str] | None:
        colour[n] = GREY
        stack.append(n)
        for nxt in graph[n]:
            if colour[nxt] == GREY:
                return stack[stack.index(nxt):] + [nxt]
            if colour[nxt] == WHITE:
                found = visit(nxt)
                if found:
                    return found
        stack.pop()
        colour[n] = BLACK
        return None

    for n in graph:
        if colour[n] == WHITE:
            cycle = visit(n)
            if cycle:
                return ["Dependency cycle: " + " >> ".join(cycle)]
    return []
