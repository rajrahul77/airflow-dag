"""
Command-line helper.

    python -m dag_factory.cli validate [CONFIG_DIR]          # static checks, no Airflow needed, exit 1 on errors
    python -m dag_factory.cli render   DAG_ID                # print the fully-merged spec as JSON
    python -m dag_factory.cli show     [DAG_ID]              # build with Airflow and print the task graph

Use --config-dir DIR (before the command) to read configs from another folder.

Inside Docker:  docker compose exec airflow-scheduler python -m dag_factory.cli validate
"""

from __future__ import annotations

import argparse
import json
import sys

from dag_factory.loader import default_config_dir, load_pipeline_specs
from dag_factory.validator import validate_spec


def cmd_validate(args) -> int:
    config_dir = args.path or args.config_dir
    specs = load_pipeline_specs(config_dir, args.env)
    if not specs:
        print(f"No pipeline configs found in {config_dir or default_config_dir()}")
        return 1
    failed, seen = 0, {}
    for item in specs:
        errors = [item.error] if item.error else validate_spec(item.spec)
        if not item.error and item.dag_id in seen:
            errors.append(f"dag_id '{item.dag_id}' already defined in {seen[item.dag_id]}")
        seen.setdefault(item.dag_id, item.source)
        status = "OK  " if not errors else "FAIL"
        print(f"[{status}] {item.dag_id:<40} {item.source}")
        for err in errors:
            print(f"         - {err}")
        failed += bool(errors)
    print(f"\n{len(specs) - failed} valid, {failed} invalid")
    return 1 if failed else 0


def cmd_render(args) -> int:
    for item in load_pipeline_specs(args.config_dir, args.env):
        if item.dag_id == args.dag_id:
            print(json.dumps(item.spec if item.spec else {"error": item.error}, indent=2, default=str))
            return 0
    print(f"dag_id '{args.dag_id}' not found", file=sys.stderr)
    return 1


def cmd_show(args) -> int:
    from dag_factory.builder import generate_dags

    dags = generate_dags(args.config_dir, args.env, on_error="placeholder")
    for dag_id, dag in dags.items():
        if args.dag_id and dag_id != args.dag_id:
            continue
        print(f"\n=== {dag_id}  schedule={getattr(dag, 'schedule', None)!r}  tags={sorted(dag.tags or [])}")
        for task in sorted(dag.tasks, key=lambda t: t.task_id):
            downstream = sorted(task.downstream_task_ids)
            kind = type(task).__name__
            print(f"  {task.task_id:<45} {kind:<28} -> {', '.join(downstream) or '(end)'}")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="dag_factory")
    parser.add_argument("--env", help="override DAG_FACTORY_ENV (dev/qa/prod)")
    parser.add_argument("--config-dir", help="pipelines folder (default: $DAG_FACTORY_CONFIG_DIR)")
    sub = parser.add_subparsers(dest="command", required=True)

    p_val = sub.add_parser("validate")
    p_val.add_argument("path", nargs="?", help="config folder (default: the pipelines folder)")
    p_val.set_defaults(func=cmd_validate)

    p_ren = sub.add_parser("render")
    p_ren.add_argument("dag_id")
    p_ren.set_defaults(func=cmd_render)

    p_show = sub.add_parser("show")
    p_show.add_argument("dag_id", nargs="?")
    p_show.set_defaults(func=cmd_show)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
