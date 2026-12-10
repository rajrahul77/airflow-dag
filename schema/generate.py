"""Regenerate pipeline.schema.json:   python schema/generate.py

The schema gives autocomplete, hover docs and red squiggles for YAML / JSON pipelines in
VS Code (see .vscode/settings.json) and any editor that speaks JSON Schema.
"""

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "include"))

from dag_factory.operators import BUILTIN_TYPES  # noqa: E402

DURATION = {"type": ["string", "number"], "description": "Duration: '30s', '5m', '1h30m', '2d', or seconds as a number",
            "examples": ["5m", "1h"]}
STR_OR_LIST = {"anyOf": [{"type": "string"}, {"type": "array", "items": {"type": "string"}}]}
TRIGGER_RULES = ["all_success", "all_failed", "all_done", "all_done_min_one_success", "all_skipped", "one_success",
                 "one_failed", "one_done", "none_failed", "none_failed_min_one_success", "none_skipped", "always"]

TASK = {
    "type": "object",
    "description": "A task. Any key not listed here is passed to the operator as an argument.",
    "properties": {
        "type": {
            "anyOf": [{"enum": sorted(BUILTIN_TYPES)}, {"type": "string"}],
            "description": "Task type (or an alias from operator_aliases). Optional when bash_command, "
                           "python_callable, sql or trigger_dag_id is set. `python dagctl.py types` lists them.",
        },
        "operator": {"type": "string", "description": "Full class path of any operator, instead of `type`.",
                     "examples": ["airflow.providers.amazon.aws.operators.s3.S3CreateObjectOperator"]},
        "bash_command": {"type": "string", "description": "Shell command (makes this a bash task). Jinja like {{ ds }} works."},
        "python_callable": {"type": "string", "description": "Dotted path to a function, e.g. callables.common.log_message "
                                                             "(makes this a python task)."},
        "op_kwargs": {"type": ["object", "string"], "description": "Keyword arguments for python_callable."},
        "op_args": {"type": "array", "description": "Positional arguments for python_callable."},
        "sql": {"type": ["string", "array"], "description": "SQL to run (makes this a sql task). Needs conn_id."},
        "conn_id": {"type": "string", "description": "Airflow Connection id."},
        "trigger_dag_id": {"type": "string", "description": "DAG to trigger (makes this a trigger_dag task)."},
        "upstream": {**STR_OR_LIST, "description": "Tasks or groups that must finish first."},
        "depends_on": {**STR_OR_LIST, "description": "Same as upstream."},
        "group": {"type": "string", "description": "Task group to put this task in."},
        "template": {"type": "string", "description": "Name of an entry in task_templates to start from."},
        "foreach": {
            "description": "Make one task per item. Use [[item]] (or [[<as>]]) in values.",
            "anyOf": [
                {"type": "array"},
                {"type": "object", "properties": {"items": {"type": "array"}, "as": {"type": "string"}},
                 "required": ["items"]},
            ],
        },
        "expand": {"type": "object", "description": "Dynamic task mapping at run time, e.g. { op_kwargs: \"xcom:other_task\" }."},
        "enabled": {"type": "boolean", "description": "false drops the task and its dependency links."},
        "task_id": {"type": "string", "description": "Override the task id (defaults to the key)."},
        "description": {"type": "string", "description": "Shown as task docs in the UI."},
        "trigger_rule": {"enum": TRIGGER_RULES},
        "retries": {"type": "integer", "minimum": 0},
        "retry_delay": DURATION,
        "execution_timeout": DURATION,
        "pool": {"type": "string"},
        "outlets": {"type": "array", "items": {"type": "string"}, "description": "Asset URIs this task updates."},
        "on_failure_callback": {"type": "string", "description": "Dotted path to a function."},
        "on_success_callback": {"type": "string", "description": "Dotted path to a function."},
    },
}

DAG = {
    "type": "object",
    "description": "DAG settings. Unknown keys are reported by `python dagctl.py validate`.",
    "properties": {
        "dag_id": {"type": "string", "description": "Defaults to the file name."},
        "description": {"type": "string"},
        "schedule": {
            "description": "Cron ('0 2 * * *'), preset ('@daily'), duration ('30m'), null (manual only), "
                           "or { assets: [...], mode: any|all } to run when data is updated.",
            "anyOf": [
                {"type": "null"},
                {"type": "string", "examples": ["@daily", "@hourly", "0 2 * * *", "30m"]},
                {"type": "object", "properties": {"assets": {"type": "array", "items": {"type": "string"}},
                                                  "mode": {"enum": ["any", "all"]}}, "required": ["assets"]},
            ],
        },
        "start_date": {"type": "string", "description": "ISO date, e.g. 2026-01-01. Default comes from _defaults.conf."},
        "end_date": {"type": "string"},
        "timezone": {"type": "string", "examples": ["UTC", "Europe/London", "Asia/Kolkata"]},
        "catchup": {"type": "boolean"},
        "tags": {"type": "array", "items": {"type": "string"}},
        "params": {"type": "object", "description": "Run parameters, used as {{ params.name }}."},
        "default_args": {"type": "object", "description": "Applied to every task: owner, retries, retry_delay ...",
                         "properties": {"owner": {"type": "string"}, "retries": {"type": "integer"},
                                        "retry_delay": DURATION, "execution_timeout": DURATION}},
        "max_active_runs": {"type": "integer"},
        "max_active_tasks": {"type": "integer"},
        "dagrun_timeout": DURATION,
        "enabled": {"type": "boolean", "description": "false leaves the DAG out."},
        "on_failure_callback": {"type": "string"},
        "on_success_callback": {"type": "string"},
    },
}

TASK_OR_SHELL = {"anyOf": [{"type": "string", "description": "Shorthand: a shell command (bash task)."},
                           {"$ref": "#/definitions/task"}, {"type": "null"}]}

PIPELINE = {
    "type": "object",
    "properties": {
        "dag": {"$ref": "#/definitions/dag"},
        "tasks": {"type": "object", "description": "task name -> task", "additionalProperties": TASK_OR_SHELL},
        "dependencies": {**STR_OR_LIST, "description": "Run order, e.g. \"a >> [b, c] >> d\". Group names stand for every task in the group."},
        "task_groups": {"type": "object", "additionalProperties": {"type": "object", "properties": {
            "tooltip": {"type": "string"}, "parent": {"type": "string"}, "default_args": {"type": "object"}}}},
        "task_defaults": {"$ref": "#/definitions/task"},
        "task_templates": {"type": "object", "additionalProperties": {"$ref": "#/definitions/task"}},
        "operator_aliases": {"type": "object", "additionalProperties": {"type": "string"}},
        "overrides": {"type": "object", "description": "Per DAG_FACTORY_ENV, e.g. prod: { dag: { schedule: '@hourly' } }"},
    },
}

SCHEMA = {
    "$schema": "http://json-schema.org/draft-07/schema#",
    "title": "dag_factory pipeline",
    "description": "A pipeline config turned into an Airflow DAG by dag_factory.",
    "definitions": {"task": TASK, "dag": DAG},
    **PIPELINE,
}
SCHEMA["properties"]["dags"] = {"type": "object", "description": "Several DAGs in one file: dag name -> pipeline",
                                "additionalProperties": {"type": "object"}}

if __name__ == "__main__":
    out = Path(__file__).with_name("pipeline.schema.json")
    out.write_text(json.dumps(SCHEMA, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {out}")
