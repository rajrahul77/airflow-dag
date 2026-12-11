# Config reference

Everything a pipeline config can contain. If you're starting out, read the [README](../README.md)
first: it walks you through your first pipeline. Run `python dagctl.py types` for the task types and the keys each one needs.

Examples here use HOCON (`.conf`). The same keys work in YAML and JSON:

| HOCON | YAML | JSON |
|---|---|---|
| `retries = 3` | `retries: 3` | `"retries": 3` |
| `op_kwargs { a = 1 }` | `op_kwargs: {a: 1}` | `"op_kwargs": {"a": 1}` |
| `# comment` | `# comment` | (no comments) |

---

## File shape

```hocon
dag { ... }              # DAG settings                        (optional: everything has a default but `tasks`)
tasks { ... }            # task name -> task config            (required)
dependencies = "a >> b"  # run order, one string or a list     (optional)
task_groups { ... }      # group name -> TaskGroup settings    (optional; groups are auto-created when a task uses one)
task_defaults { ... }    # merged into every task in this file (optional)
task_templates { ... }   # reusable task presets               (optional)
operator_aliases { ... } # short type names -> operator classes (optional)
overrides { prod { ... } } # per-environment overrides         (optional)
```

## `dag` block

| Key | Example | Notes |
|---|---|---|
| `dag_id` | `"sales_daily"` | Defaults to the file name (or the key under `dags {}`) |
| `schedule` | `"0 2 * * *"`, `"@daily"`, `"30m"`, `null` | `{ assets = ["s3://..."], mode = any }` for data-aware scheduling. `null` = manual runs only |
| `start_date` / `end_date` | `"2026-12-01"`, `"2026-12-01T06:00:00"` | Interpreted in `timezone`. `start_date` defaults to the one in `_defaults.conf` |
| `timezone` | `"Asia/Kolkata"` | Default `UTC` |
| `default_args` | `{ retries = 3, retry_delay = "5m", owner = "team" }` | Durations: `30s`, `5m`, `1h30m`, `2d` |
| `params` | `{ load_mode = "incremental" }` | Use in tasks as `{{ params.load_mode }}`; can be overridden per run |
| `tags`, `description`, `catchup`, `max_active_runs`, `max_active_tasks`, `dagrun_timeout`, `on_failure_callback`, … | | Passed to Airflow's `DAG(...)`. Misspelled keys are reported by `validate` |
| `enabled` | `false` | Leaves the DAG out |

`validate` also points out Airflow 2 names: `schedule_interval` → `schedule`, `concurrency` → `max_active_tasks`.

## Tasks

The task name is the key. A task can be written three ways:

```hocon
tasks {
  # 1. A string is a shell command (a bash task)
  say_hi = "echo hi {{ ds }}"

  # 2. An object; `type` is inferred from the main key
  transform {
    python_callable = "callables.common.log_message"     # -> python
    op_kwargs { message = "hi" }
  }

  # 3. An object with an explicit type (needed for branch, short_circuit, sensors, aliases ...)
  gate {
    type = short_circuit
    python_callable = "callables.common.check_threshold"
    op_kwargs { value = 10, minimum = 5 }
  }

  done { }    # no operator keys -> an empty marker task
}
```

Type inference, checked in this order: `trigger_dag_id` → `trigger_dag`, `bash_command` → `bash`,
`python_callable` → `python`, `sql` → `sql`. A task with none of those and only common keys
(`upstream`, `trigger_rule`, `retries`, `outlets` …) is `empty`. Anything else needs an explicit `type`.

### All task keys

```hocon
my_task {
  type = bash                      # built-in type, or an alias from operator_aliases
  # operator = "airflow.providers.x.operators.y.SomeOperator"   # OR any operator by class path
  bash_command = "echo {{ ds }}"   # every key not listed here is passed to the operator as an argument
  upstream = [other_task, some_group]   # also accepts depends_on, or a single string
  group = extract                  # put the task in a TaskGroup
  template = shell_step            # start from task_templates.shell_step
  trigger_rule = "all_done"
  retries = 5
  retry_delay = "10m"
  execution_timeout = "1h"
  pool = "db_pool"
  outlets = ["s3://bucket/path"]   # asset URIs; finishing the task updates them
  on_failure_callback = "callables.common.notify_failure"
  description = "Shown as task docs in the UI"
  task_id = "custom_id"            # defaults to the key
  enabled = false                  # drops the task and its dependency links
}
```

### Built-in types

| type | Operator | Required keys |
|---|---|---|
| `empty` | EmptyOperator | – |
| `bash` | BashOperator | `bash_command` |
| `python` | PythonOperator | `python_callable` (dotted path) |
| `branch` | BranchPythonOperator | `python_callable` |
| `short_circuit` | ShortCircuitOperator | `python_callable` |
| `trigger_dag` | TriggerDagRunOperator | `trigger_dag_id` |
| `sql` / `sql_check` | SQLExecuteQueryOperator / SQLCheckOperator | `sql` (+ `conn_id`) |
| `http` | HttpOperator | – (`http_conn_id`, `endpoint`) |
| `file_sensor` | FileSensor | `filepath` |
| `sql_sensor` | SqlSensor | `conn_id`, `sql` |
| `http_sensor` | HttpSensor | – |
| `external_task_sensor` | ExternalTaskSensor | `external_dag_id` |
| `time_delta_sensor` | TimeDeltaSensor | – (`delta`) |

**You can use any other operator without changing code.** Either set `operator = "full.class.Path"` on the
task, or add a short alias in `_defaults.conf → operator_aliases`. Install its provider in `requirements.txt`
first, then `python dagctl.py restart --build`.

## Python functions

Set `python_callable`, `response_check`, `*_callback` and similar keys to dotted import paths. Put reusable
functions in `include/callables/` and drive them with `op_kwargs`. You write a function once and then use it
from any number of configs. Any other argument can also take a function: prefix the value with `import:`
(for example, `"import:callables.common.my_fn"`).

A new `.py` file in `include/` needs `python dagctl.py restart`. Edits to an existing one are picked up on the next parse.

## Dependencies

Three ways, which can be mixed:

```hocon
dependencies = "start >> [extract, audit] >> load"         # 1. one chain, like Python's >>
dependencies = ["a >> b", "c >> b"]                         #    or several
tasks { b { upstream = [a] } }                              # 2. on the task
tasks { x { upstream = [extract] } }                        # 3. a group, or a foreach base name, means all its tasks
```

`[b, c]` runs b and c in parallel. `<<` works too (`"load << extract"`), but don't mix `>>` and `<<` in one chain.

## `foreach`: generate N tasks from a list (when the DAG is parsed)

```hocon
load_table {
  bash_command = "load [[table]]"
  foreach { items = ["orders", "customers"], as = table }      # or foreach = [...] which uses [[item]]
}
# -> load_table__orders, load_table__customers.  `upstream = [load_table]` depends on all of them.
# With object items, use [[src.name]]. Set task_id = "load_[[table]]" to choose the names yourself.
```

`[[...]]` placeholders are filled in when the DAG is built. `{{ ... }}` Jinja is left for Airflow to render at run time.

## `expand`: dynamic task mapping (at run time, from XCom)

```hocon
discover { python_callable = "callables.common.list_items", op_kwargs { items = [...] } }
process  { python_callable = "callables.common.process_item",
           expand { op_kwargs = "xcom:discover" } }       # one mapped instance per list element
```

Use `foreach` when you know the list when you write the config. Use `expand` when the list is only known at run time.

## Shared defaults, templates, environments, env vars

* `pipelines/_defaults.conf` is merged under every pipeline. Tags add up instead of replacing each other.
  Files and folders whose names start with `_` or `.` are never turned into DAGs.
* `task_templates { name { ... } }` + `template = name` on a task: the template is merged under the task.
* `overrides { prod { dag { schedule = "@hourly" } } }` applies when `DAG_FACTORY_ENV=prod`.
* `"${env:VAR}"` / `"${env:VAR:default}"` works in any format. HOCON also has native `${?VAR}` and `${some.path}`.
* One file can define many DAGs with `dags { dag_a { ... }, dag_b { ... } }`. Keys outside `dags` are shared by all of them.

Merge order, later wins: `_defaults` → file-level keys → the DAG's own spec → `overrides.<env>` → `${env:...}` substitution.
For a task: `task_defaults` → `template` → the task itself.
See the final result with `python dagctl.py render <dag_id>`.

---

## Commands

| `python dagctl.py …` | What it does | Without dagctl |
|---|---|---|
| `setup` | First run: `.env`, build, start, wait for the UI | `docker compose up -d --build` |
| `up` / `down` / `restart [--build]` | Start / stop / restart Airflow | `docker compose up -d` / `down` / `restart` |
| `status` | Container state + whether the UI answers | `docker compose ps` |
| `logs [service] [-f]` | Logs (default: `airflow-dag-processor`, where parse errors show) | `docker compose logs airflow-dag-processor` |
| `new NAME [-t basic\|etl] [-f conf\|yaml\|json]` | Create a pipeline from a starter | – |
| `validate [FILE]` | Check all configs, or one file | `PYTHONPATH=include python -m dag_factory.cli validate` |
| `types` | Task types and their required keys | `… -m dag_factory.cli types` |
| `show [DAG_ID]` | The task graph Airflow will build | `… -m dag_factory.cli show` |
| `render DAG_ID` | The fully merged config as JSON | `… -m dag_factory.cli render DAG_ID` |
| `run DAG_ID [DATE] [--conf JSON]` | Run once now, logs in the terminal | `docker compose exec airflow-scheduler airflow dags test DAG_ID` |
| `test` | Run the test suite | `pytest -q` |
| `shell` | Bash inside the scheduler container | `docker compose exec airflow-scheduler bash` |
| `package [-o FILE]` | Clean ZIP in `dist/` (validates first; no `.env`, logs, caches) | – |
| `reset` | Stop and delete the Airflow database | `docker compose down -v` |

Global options go before the command: `python dagctl.py --env prod render sales_daily_pipeline`,
`--config-dir path/to/pipelines`.

`new`, `validate`, `types` and `render` run on your machine when `pip install -r requirements-dev.txt` is done.
Otherwise they run inside the Airflow container. `show` needs Airflow, so it normally runs in the container.

## Settings (environment variables, in `.env`)

| Variable | Default | Purpose |
|---|---|---|
| `AIRFLOW_PORT` | `8080` | Port of the web UI |
| `DAG_FACTORY_CONFIG_DIR` | `/opt/airflow/pipelines` | Where configs are read from (searched recursively; `_*` / `.*` are skipped) |
| `DAG_FACTORY_ENV` | `dev` | Which `overrides.<env>` block to apply |
| `DAG_FACTORY_ON_ERROR` | `placeholder` | `placeholder` (show a red config-error DAG) · `skip` · `raise` (an import error hides every generated DAG) |

## Editor support

YAML and JSON pipelines get autocomplete, hover docs and inline errors in VS Code. Open the project folder and
install the recommended extensions when prompted. The schema is `schema/pipeline.schema.json`; regenerate it
with `python schema/generate.py` after adding built-in types.

## Going beyond Docker Desktop

* The image already bakes in `include/`, `pipelines/` and `dags/`. The bind mounts in compose are only for local editing.
* For production, switch `AIRFLOW__CORE__EXECUTOR` to Celery or Kubernetes, set a real `FERNET_KEY` and JWT secret,
  and keep pipelines in Git. `.github/workflows/validate-pipelines.yml` runs `validate` and the tests on every push.
* Keep secrets out of configs. Use Airflow Connections (`conn_id = "..."`) and `{{ var.value.x }}` templates,
  which are resolved at run time, not when the DAG is parsed.
