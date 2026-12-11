# Config-driven Airflow DAGs (HOCON / JSON / YAML)

You describe pipelines in config files. One Python file turns each config into an Airflow DAG,
with its tasks, task groups, dependencies, schedule, retries and callbacks.
To add or change a pipeline you **edit a config file**. You don't write DAG code.

Tested on **Apache Airflow 3.4.0** (it also falls back to Airflow 2.x imports).

```
pipelines/*.conf|json|yaml  ──►  dag_factory (validate → expand → build)  ──►  Airflow DAGs
                                       ▲
              dags/config_driven_dags.py  (the only DAG file; Airflow re-parses it every 30 s)
```

## Project layout

```
airflow-dynamic-dags/
├── docker-compose.yaml        Airflow 3.4 + Postgres, LocalExecutor (Docker Desktop friendly)
├── Dockerfile                 official image + pyhocon + providers
├── requirements.txt           add providers here
├── .env.example               copy to .env
├── dags/
│   └── config_driven_dags.py  ← the only DAG file; never needs editing
├── include/
│   ├── dag_factory/           the engine
│   │   ├── loader.py          find + parse + merge configs (defaults, env overrides, env vars)
│   │   ├── normalize.py       templates, foreach, groups, dependency chains → flat graph
│   │   ├── validator.py       static checks (cycles, unknown refs, missing args) – no Airflow needed
│   │   ├── operators.py       type name → operator class registry
│   │   ├── builder.py         builds DAG / TaskGroup / operator objects
│   │   └── cli.py             validate / render / show
│   └── callables/common.py    reusable Python functions referenced from configs
├── pipelines/                 ← YOUR PIPELINES LIVE HERE
│   ├── _defaults.conf         shared defaults, templates, operator aliases
│   ├── hello_world.conf
│   ├── sales_daily.conf       groups, foreach, branch, short-circuit, assets, overrides
│   ├── customer_ingest.json   chains, foreach over objects, runtime mapping, trigger DAG
│   └── finance/regional_reports.conf   one file → 3 DAGs, asset-triggered
└── tests/test_pipelines.py    validates + builds every config (run in CI)
```

## Quick start (Docker Desktop)

Give Docker Desktop at least **4 GB RAM** (Settings → Resources).

```bash
cp .env.example .env            # Windows PowerShell:  copy .env.example .env
docker compose build
docker compose up airflow-init  # first time only: DB migrate, admin user, config validation
docker compose up -d
```

Open **http://localhost:8080** and log in as `airflow` / `airflow`. You should see six DAGs:
`hello_world`, `sales_daily_pipeline`, `customer_ingest` and `regional_report_{apac,emea,amer}`.
They start paused. Unpause one and trigger it.

> To try the branch, trigger `sales_daily_pipeline` with the config `{"load_mode": "full"}`.
> `publish` updates the asset `s3://warehouse/sales/fact_sales`, which then starts the three `regional_report_*` DAGs.

## Adding a pipeline (the everyday workflow)

The simplest pipeline is just tasks and their order. `dag_id` comes from the file name, and
`start_date`, retries and owner come from `pipelines/_defaults.conf`:

```hocon
# pipelines/my_pipeline.conf
dag { schedule = "@daily" }

tasks {
  extract = "echo extracting {{ ds }}"                  # a string is a shell command
  transform {
    python_callable = "callables.common.log_message"    # type = python is implied
    op_kwargs { message = "transforming {{ ds }}" }
  }
  load { bash_command = "echo loading", retries = 3 }   # type = bash is implied
}

dependencies = "extract >> transform >> load"
```

The same in YAML (`pipelines/my_pipeline.yaml`):

```yaml
dag:
  schedule: "@daily"
tasks:
  extract: "echo extracting {{ ds }}"
  transform:
    python_callable: callables.common.log_message
    op_kwargs: { message: "transforming {{ ds }}" }
  load: { bash_command: "echo loading", retries: 3 }
dependencies: "extract >> transform >> load"
```

1. Create `pipelines/my_pipeline.conf` (or `.json` / `.yaml`).
2. Validate it: `docker compose exec airflow-scheduler python -m dag_factory.cli validate`
3. Wait about 30 seconds. The DAG appears in the UI. You don't need a restart or a rebuild.

If a config is broken, it still appears in the UI as a DAG tagged **`config-error`**. Its docs
show the exact problem, and its only task fails with the same message. Your other DAGs are not affected.

---

> **New to writing pipelines?** Read the step-by-step guide: [docs/WRITING_PIPELINES.md](docs/WRITING_PIPELINES.md).

---

## Config reference

### File shape

```hocon
dag { ... }              # DAG settings                        (required)
tasks { ... }            # task name → task config             (required)
task_groups { ... }      # group name → TaskGroup settings     (optional)
dependencies = [ ... ]   # chain strings like "a >> [b, c] >> d" (optional)
task_defaults { ... }    # merged into every task in this file (optional)
task_templates { ... }   # reusable task presets               (optional)
operator_aliases { ... } # short type names → operator classes (optional)
overrides { prod { ... } } # per-environment overrides         (optional)
```

### `dag` block

| Key | Example | Notes |
|---|---|---|
| `dag_id` | `"sales_daily"` | Defaults to the file name (or the key under `dags {}`) |
| `schedule` | `"0 2 * * *"`, `"@daily"`, `"30m"`, `null` | `{ assets = ["s3://..."], mode = any }` for data-aware scheduling |
| `start_date` / `end_date` | `"2026-12-01"`, `"2026-12-01T06:00:00"` | Interpreted in `timezone`. `start_date` defaults to the one in `_defaults.conf` |
| `timezone` | `"Asia/Kolkata"` | Default `UTC` |
| `default_args` | `{ retries = 3, retry_delay = "5m", owner = "team" }` | Durations: `30s`, `5m`, `1h30m`, `2d` |
| `params` | `{ load_mode = "incremental" }` | Use in tasks as `{{ params.load_mode }}`; can be overridden per run |
| `tags`, `description`, `catchup`, `max_active_runs`, `dagrun_timeout`, `on_failure_callback`, … | | Anything else is passed straight to `DAG(...)` |
| `enabled` | `false` | Leaves the DAG out |

### Task config

`type` is optional when the task has `bash_command` (bash), `python_callable` (python), `sql` (sql) or
`trigger_dag_id` (trigger_dag). A task with no operator keys, like `done { }`, is an empty task.
A plain string is a shell command: `say_hi = "echo hi"`. Set `type` explicitly for `branch`,
`short_circuit`, sensors and aliases.

```hocon
tasks {
  my_task {
    type = bash                      # built-in type, or an alias from operator_aliases
    # operator = "airflow.providers.x.operators.y.SomeOperator"   # OR any operator by class path
    bash_command = "echo {{ ds }}"   # every other key is passed to the operator as an argument
    upstream = [other_task, some_group]   # also accepts depends_on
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
    enabled = false                  # drops the task and its dependency links
  }
}
```

Built-in `type`s:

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
| `file_sensor`, `sql_sensor`, `http_sensor`, `external_task_sensor`, `time_delta_sensor` | sensors | see validator |

**You can use any other operator without changing code.** Either set `operator = "full.class.Path"` on the
task, or add a short alias in `_defaults.conf → operator_aliases`. Install its provider in `requirements.txt` first.

### Python functions

Set `python_callable`, `response_check`, `*_callback` and similar keys to dotted import paths. Put reusable
functions in `include/callables/` and drive them with `op_kwargs`. You write a function once and then use it
from any number of configs. Any other argument can also take a function: prefix the value with `import:`
(for example, `"import:callables.common.my_fn"`).

### Dependencies — 3 ways (they can be mixed)

```hocon
tasks { b { upstream = [a] } }                              # 1. on the task
dependencies = "start >> [extract, audit] >> load"         # 2. chains, like Python (one string or a list)
tasks { x { upstream = [extract] } }                        # 3. a group, or a foreach base name, fans in from all its tasks
```

### `foreach`: generate N tasks from a list (when the DAG is parsed)

```hocon
load_table {
  type = bash
  foreach { items = ["orders", "customers"], as = table }      # or foreach = [...] which uses [[item]]
  bash_command = "load [[table]]"
}
# → load_table__orders, load_table__customers.  `upstream = [load_table]` depends on all of them.
# With object items, use [[src.name]]. Set task_id = "load_[[table]]" to choose the names yourself.
```

`[[...]]` placeholders are filled in when the DAG is built. `{{ ... }}` Jinja is left for Airflow to render at run time.

### `expand`: dynamic task mapping (at run time, from XCom)

```hocon
discover { type = python, python_callable = "callables.common.list_items", op_kwargs { items = [...] } }
process  { type = python, python_callable = "callables.common.process_item",
           expand { op_kwargs = "xcom:discover" } }       # one mapped instance per list element
```

Use `foreach` when you know the list when you write the config. Use `expand` when the list is only known at run time.

### Shared defaults, templates, environments, env vars

* `pipelines/_defaults.conf` is merged under every pipeline. Tags add up instead of replacing each other.
* `task_templates { name { ... } }` + `template = name` on a task: the template is merged under the task.
* `overrides { prod { dag { schedule = "@hourly" } } }` applies when `DAG_FACTORY_ENV=prod`.
* `"${env:VAR}"` / `"${env:VAR:default}"` works in any format. HOCON also has native `${?VAR}` and `${some.path}`.
* One file can define many DAGs with `dags { dag_a { ... }, dag_b { ... } }`. Keys outside `dags` are shared by all of them.

---

## CLI

```bash
docker compose exec airflow-scheduler python -m dag_factory.cli validate              # all configs
docker compose exec airflow-scheduler python -m dag_factory.cli render sales_daily_pipeline   # final merged JSON
docker compose exec airflow-scheduler python -m dag_factory.cli show sales_daily_pipeline     # built task graph
docker compose exec airflow-scheduler pytest -q /opt/airflow/tests
docker compose exec airflow-scheduler airflow dags test hello_world 2026-12-01      # run once, no scheduler
```

`validate` and `render` don't need Airflow. Run them in CI with `PYTHONPATH=include python -m dag_factory.cli validate pipelines`.

## Settings (environment variables)

| Variable | Default | Purpose |
|---|---|---|
| `DAG_FACTORY_CONFIG_DIR` | `/opt/airflow/pipelines` | Where configs are read from (searched recursively; `_*` / `.*` are skipped) |
| `DAG_FACTORY_ENV` | `dev` | Which `overrides.<env>` block to apply |
| `DAG_FACTORY_ON_ERROR` | `placeholder` | `placeholder` (show a red config-error DAG) · `skip` · `raise` (an import error hides every generated DAG) |

## Going beyond Docker Desktop

* The image already bakes in `include/`, `pipelines/` and `dags/`. The bind mounts in compose are only for local editing.
* For production, switch `AIRFLOW__CORE__EXECUTOR` to Celery or Kubernetes, set a real `FERNET_KEY` and JWT secret,
  and keep pipelines in Git. CI runs `validate` and `pytest` before deploying.
* Keep secrets out of configs. Use Airflow Connections (`conn_id = "..."`) and `{{ var.value.x }}` templates,
  which are resolved at run time, not when the DAG is parsed.

## Troubleshooting

| Symptom | Fix |
|---|---|
| DAG missing in the UI | Run `cli validate`, then check `docker compose logs airflow-dag-processor` |
| DAG tagged `config-error` | Open its *Docs*; it lists every problem with the task name, usually with a "Did you mean …?" hint |
| `Operator for 'x' is not installed` | Add the provider to `requirements.txt`, then `docker compose build && docker compose up -d` |
| Branch skips everything | The branch function must return the full task_id, **with the group prefix** (`load.full_load`) |
| Edits not picked up | Wait 30 s (`MIN_FILE_PROCESS_INTERVAL`). A new Python file in `include/` needs `docker compose restart airflow-dag-processor` |
