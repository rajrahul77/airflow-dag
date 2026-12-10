"""
Command-line helper. The friendly front end is `python dagctl.py ...` in the project root;
this module is what it calls.

    python -m dag_factory.cli new      NAME [--template basic|etl] [--format conf|yaml|json]
    python -m dag_factory.cli validate [PATH]          # a config dir or one file; no Airflow needed, exit 1 on errors
    python -m dag_factory.cli types                    # task types you can use, with required keys
    python -m dag_factory.cli render   DAG_ID              # print the fully-merged spec as JSON
    python -m dag_factory.cli show     [DAG_ID]            # build with Airflow and print the task graph

    Global options (before the command):  --config-dir DIR   --env dev|qa|prod
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path

from dag_factory.loader import default_config_dir, load_pipeline_specs
from dag_factory.validator import validate_spec

STARTERS = Path(__file__).parent / "starters"
NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")


# --------------------------------------------------------------------------- #
# Output helpers
# --------------------------------------------------------------------------- #

_COLOR = sys.stdout.isatty() and os.environ.get("NO_COLOR") is None and os.name != "nt" or bool(os.environ.get("FORCE_COLOR"))


def _c(text: str, code: str) -> str:
    return f"\033[{code}m{text}\033[0m" if _COLOR else text


def green(t): return _c(t, "32")      # noqa: E704
def red(t): return _c(t, "31")        # noqa: E704
def bold(t): return _c(t, "1")        # noqa: E704
def dim(t): return _c(t, "2")         # noqa: E704


def _rel(path: Path) -> str:
    try:
        return str(Path(path).resolve().relative_to(Path.cwd()))
    except ValueError:
        return str(path)


# --------------------------------------------------------------------------- #
# validate
# --------------------------------------------------------------------------- #


def cmd_validate(args) -> int:
    target = Path(args.path or args.config_dir or default_config_dir())
    only_file = None
    if target.is_file():
        only_file = target.resolve()
        cfg_default = Path(args.config_dir or default_config_dir()).resolve()
        # Use the pipelines root so _defaults.conf is applied, even for a file in a sub-folder.
        target = cfg_default if cfg_default in only_file.parents else only_file.parent
    elif not target.exists():
        print(red(f"Not found: {target}"))
        return 1

    specs = load_pipeline_specs(target, args.env)
    if only_file:
        specs = [s for s in specs if Path(s.source).resolve() == only_file]
        if not specs and only_file.name.startswith(("_", ".")):
            print(dim(f"{only_file.name} starts with '_' or '.', so it is a shared file, not a pipeline. Validating everything instead."))
            specs = load_pipeline_specs(target, args.env)
    if not specs:
        print(f"No pipeline configs found in {_rel(target)}")
        print(dim("Create one with:  python dagctl.py new my_pipeline"))
        return 1

    failed, seen = 0, {}
    for item in specs:
        errors = [item.error] if item.error else validate_spec(item.spec)
        if not item.error and item.dag_id in seen:
            errors.append(f"dag_id '{item.dag_id}' already defined in {_rel(seen[item.dag_id])}")
        seen.setdefault(item.dag_id, item.source)
        status = green("OK  ") if not errors else red("FAIL")
        print(f"[{status}] {item.dag_id:<40} {dim(_rel(item.source))}")
        for err in errors:
            print(f"         {red('-')} {err}")
        failed += bool(errors)
    summary = f"{len(specs) - failed} valid, {failed} invalid"
    print("\n" + (red(summary) if failed else green(summary)))
    return 1 if failed else 0


# --------------------------------------------------------------------------- #
# new
# --------------------------------------------------------------------------- #


def cmd_new(args) -> int:
    name = args.name.strip()
    if not NAME_RE.match(name):
        suggestion = re.sub(r"[^a-z0-9_]+", "_", name.lower()).strip("_")
        print(red(f"'{name}' is not a valid pipeline name: use lower-case letters, digits and '_'"))
        if suggestion and NAME_RE.match(suggestion):
            print(f"Try:  python dagctl.py new {suggestion}")
        return 1

    fmt = args.format
    starter_ext = "conf" if fmt == "conf" else "yaml"
    starter = STARTERS / f"{args.template}.{starter_ext}"
    if not starter.exists():
        choices = sorted({p.stem for p in STARTERS.glob("*.*")})
        print(red(f"Unknown template '{args.template}'. Choose one of: {', '.join(choices)}"))
        return 1

    config_dir = Path(args.config_dir) if args.config_dir else default_config_dir()
    config_dir.mkdir(parents=True, exist_ok=True)
    target = config_dir / f"{name}.{fmt}"
    existing = [p for p in config_dir.rglob(f"{name}.*") if p.suffix in {".conf", ".hocon", ".json", ".yaml", ".yml"}]
    if existing:
        print(red(f"{_rel(existing[0])} already exists. Pick another name or edit that file."))
        return 1

    text = starter.read_text(encoding="utf-8")
    text = text.replace("__DAG_ID__", name).replace("__FILE__", _rel(target).replace(os.sep, "/"))
    if fmt == "json":
        import yaml

        text = json.dumps(yaml.safe_load(text), indent=2) + "\n"
    target.write_text(text, encoding="utf-8")

    print(green(f"Created {_rel(target)}") + f"  (template: {args.template})\n")
    print(bold("Next steps"))
    print(f"  1. Edit {_rel(target)}")
    print(f"  2. Check it:        python dagctl.py validate {_rel(target)}")
    print(f"  3. Within ~30 s '{name}' shows up in the Airflow UI. Unpause it, then press Trigger.")
    print(f"     Or run it once from the terminal:  python dagctl.py run {name}")
    return 0


# --------------------------------------------------------------------------- #
# types
# --------------------------------------------------------------------------- #

TYPE_EXAMPLES = {
    "empty": "start { }",
    "bash": 'say_hi = "echo hi"     or   say_hi { bash_command = "echo hi" }',
    "python": 'step { python_callable = "callables.common.log_message", op_kwargs { message = "hi" } }',
    "branch": 'pick { type = branch, python_callable = "callables.common.choose_branch", op_kwargs {...} }',
    "short_circuit": 'gate { type = short_circuit, python_callable = "callables.common.check_threshold", op_kwargs {...} }',
    "trigger_dag": 'kick { trigger_dag_id = "other_dag", conf { key = "value" } }',
    "sql": 'q { sql = "SELECT 1", conn_id = "my_postgres" }',
    "sql_check": 'chk { type = sql_check, sql = "SELECT COUNT(*) > 0 FROM t", conn_id = "my_postgres" }',
    "http": 'call { type = http, http_conn_id = "my_api", endpoint = "/health", method = "GET" }',
    "file_sensor": 'wait { type = file_sensor, filepath = "/data/in/{{ ds }}.csv", poke_interval = 60 }',
    "sql_sensor": 'wait { type = sql_sensor, conn_id = "db", sql = "SELECT 1 FROM t WHERE d = \'{{ ds }}\'" }',
    "http_sensor": 'wait { type = http_sensor, http_conn_id = "my_api", endpoint = "/ready" }',
    "external_task_sensor": 'wait { type = external_task_sensor, external_dag_id = "other_dag" }',
    "time_delta_sensor": 'wait { type = time_delta_sensor, delta = "10m" }',
}


def cmd_types(args) -> int:
    from dag_factory.loader import load_defaults
    from dag_factory.normalize import TYPE_INFERENCE
    from dag_factory.operators import BUILTIN_TYPES
    from dag_factory.validator import REQUIRED_ARGS

    inferred = {t: k for k, t in TYPE_INFERENCE}
    print(bold("Built-in task types") + dim("   (set with  type = <name>)\n"))
    for name, paths in BUILTIN_TYPES.items():
        required = ", ".join(REQUIRED_ARGS.get(name, [])) or "-"
        auto = f"  (automatic when `{inferred[name]}` is set)" if name in inferred else ""
        if name == "empty":
            auto = "  (automatic when a task has no operator keys)"
        print(f"  {bold(f'{name:<22}')} {paths[0].rsplit('.', 1)[-1]}{dim(auto)}")
        print(f"  {'':<22} needs: {required}")
        if name in TYPE_EXAMPLES:
            print(f"  {'':<22} {dim(TYPE_EXAMPLES[name])}")
    try:
        aliases = (load_defaults(Path(args.config_dir) if args.config_dir else default_config_dir()) or {}).get("operator_aliases") or {}
    except Exception:  # noqa: BLE001
        aliases = {}
    if aliases:
        print("\n" + bold("Your aliases") + dim("   (pipelines/_defaults.conf -> operator_aliases)"))
        for alias, target in aliases.items():
            print(f"  {alias:<22} {target}")
    print("\n" + dim('Any other operator: operator = "airflow.providers.x.operators.y.SomeOperator" '
                     "(install its provider in requirements.txt)."))
    return 0


# --------------------------------------------------------------------------- #
# render / show
# --------------------------------------------------------------------------- #


def cmd_render(args) -> int:
    ids = []
    for item in load_pipeline_specs(args.config_dir, args.env):
        ids.append(item.dag_id)
        if item.dag_id == args.dag_id:
            print(json.dumps(item.spec if item.spec else {"error": item.error}, indent=2, default=str))
            return 0
    from dag_factory.utils import did_you_mean

    print(f"dag_id '{args.dag_id}' not found{did_you_mean(args.dag_id, ids)}", file=sys.stderr)
    return 1


def cmd_show(args) -> int:
    from dag_factory.builder import generate_dags

    dags = generate_dags(args.config_dir, args.env, on_error="placeholder")
    if args.dag_id and args.dag_id not in dags:
        from dag_factory.utils import did_you_mean

        print(f"dag_id '{args.dag_id}' not found{did_you_mean(args.dag_id, dags)}", file=sys.stderr)
        return 1
    for dag_id, dag in dags.items():
        if args.dag_id and dag_id != args.dag_id:
            continue
        print(f"\n=== {bold(dag_id)}  schedule={getattr(dag, 'schedule', None)!r}  tags={sorted(dag.tags or [])}")
        for task in sorted(dag.tasks, key=lambda t: t.task_id):
            downstream = sorted(task.downstream_task_ids)
            kind = type(task).__name__
            print(f"  {task.task_id:<45} {kind:<28} -> {', '.join(downstream) or '(end)'}")
    return 0


# --------------------------------------------------------------------------- #


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="dag_factory")
    parser.add_argument("--env", help="override DAG_FACTORY_ENV (dev/qa/prod)")
    parser.add_argument("--config-dir", help="pipelines folder (default: $DAG_FACTORY_CONFIG_DIR or ./pipelines)")
    sub = parser.add_subparsers(dest="command", required=True)

    p_new = sub.add_parser("new", help="create a pipeline config from a starter template")
    p_new.add_argument("name", help="pipeline / dag_id, e.g. sales_daily")
    p_new.add_argument("--template", "-t", default="basic", help="basic (default) or etl")
    p_new.add_argument("--format", "-f", default="conf", choices=["conf", "yaml", "json"])
    p_new.set_defaults(func=cmd_new)

    p_val = sub.add_parser("validate", help="check configs without Airflow")
    p_val.add_argument("path", nargs="?", help="a config file or folder (default: the pipelines folder)")
    p_val.set_defaults(func=cmd_validate)

    p_types = sub.add_parser("types", help="list task types and the keys they need")
    p_types.set_defaults(func=cmd_types)

    p_ren = sub.add_parser("render", help="print a pipeline's fully merged config")
    p_ren.add_argument("dag_id")
    p_ren.set_defaults(func=cmd_render)

    p_show = sub.add_parser("show", help="build DAGs with Airflow and print the task graph")
    p_show.add_argument("dag_id", nargs="?")
    p_show.set_defaults(func=cmd_show)
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
