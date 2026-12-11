# Airflow DAGs from config files

Write Airflow pipelines as small config files (HOCON, YAML or JSON) instead of Python.
Save the file and the DAG appears in Airflow about 30 seconds later. There's nothing to restart and no Python to write.

```hocon
# pipelines/hello_world.conf
dag {
  schedule = "@daily"
}

tasks {
  say_hello = "echo 'Hello {{ ds }}'"                     # a shell command
  greet {
    python_callable = "callables.common.log_message"      # a Python function
    op_kwargs { message = "Python step" }
  }
  done { }                                                # an empty marker task
}

dependencies = "say_hello >> greet >> done"
```

Runs on **Apache Airflow 3.4** with Docker Desktop. It also falls back to Airflow 2.x imports.

- [Quick start](#quick-start)
- [Your first pipeline](#your-first-pipeline)
- [Cheat sheet](#cheat-sheet)
- [Troubleshooting](#troubleshooting)
- [Full config reference](docs/reference.md)

---

## Quick start

You need **Docker Desktop** (or Docker Engine with Compose 2.24+), running, with at least 4 GB of memory
(Docker Desktop → Settings → Resources). Python 3.9+ is recommended but not required.

**1. Get the files.** Download the ZIP (GitHub: *Code → Download ZIP*) and unzip it anywhere,
or `git clone` the repo. The folder name doesn't matter.

**2. Start Airflow** from inside that folder:

| Windows | macOS / Linux |
|---|---|
| double-click **`start.bat`** | `sh start.sh` |

Both run `python dagctl.py setup`: it creates `.env`, builds the image, starts Airflow and waits until the UI
is ready. Without Python they fall back to plain `docker compose up -d --build`. The first run downloads
about 1 GB and takes a few minutes; later starts take seconds.

**3. Open http://localhost:8080** and log in as `airflow` / `airflow`.

You'll see the example DAGs: `hello_world`, `sales_daily_pipeline`, `customer_ingest` and `regional_report_*`.
They start paused. Click the toggle to unpause one, then press **Trigger**.

To stop: **`stop.bat`** / `sh stop.sh` (run history is kept).

> Port 8080 taken? Set `AIRFLOW_PORT=8081` in `.env` and start again.
> Behind a corporate proxy? Configure it in Docker Desktop (Settings → Resources → Proxies) so the image build can download packages.

<details>
<summary>Without the start scripts (plain Docker commands)</summary>

```bash
cp .env.example .env                 # optional; Windows: copy .env.example .env
docker compose up -d --build         # airflow-init runs first, automatically
docker compose down                  # stop
```

</details>

### Sharing your version as a ZIP

After adding your own pipelines, make a clean ZIP for colleagues or for deployment:

```bash
python dagctl.py package
```

This writes `dist/<folder>-<date>.zip` after checking every pipeline. It leaves out `.env` (your passwords),
`logs/` and caches. Whoever receives it unzips it and runs `start.bat` / `sh start.sh`.

**Optional, for instant checks while you edit:** `pip install -r requirements-dev.txt`. Then `validate`,
`new` and `types` run on your machine in under a second, without going through Docker.

---

## Your first pipeline

**1. Create it from a starter**

```bash
python dagctl.py new my_pipeline
```

This writes `pipelines/my_pipeline.conf`, a working three-step pipeline with comments.
Use `-f yaml` or `-f json` if you prefer those formats, and `-t etl` for a bigger starter with groups and loops.

**2. Edit it**

Open the file and change the commands. A task is one of:

```hocon
tasks {
  extract = "echo extracting {{ ds }}"                                  # shell command

  transform {                                                           # Python function
    python_callable = "callables.common.log_message"
    op_kwargs { message = "transforming {{ ds }}" }
  }

  load {
    bash_command = "echo loading"
    retries = 3                                                         # any Airflow task setting
  }
}

dependencies = "extract >> transform >> load"
```

**3. Check it**

```bash
python dagctl.py validate pipelines/my_pipeline.conf
```

Mistakes come back in plain English, usually with the fix:

```
[FAIL] my_pipeline                       pipelines/my_pipeline.conf
         - Task 'load': unknown key 'upsteam'. Did you mean 'upstream'?
         - Dependency refers to unknown task or group 'transfrom' (in extract >> transfrom). Did you mean 'transform'?
         - dag.schedule_interval: use `schedule` (schedule_interval was removed in Airflow 3)
```

**4. Run it**

Within about 30 seconds `my_pipeline` shows up in the UI. Or run it right away in the terminal, with every task's log:

```bash
python dagctl.py run my_pipeline
```

That's the whole loop: **edit → validate → run**. If you put a broken config in `pipelines/` anyway, it
shows in the UI as a DAG tagged **`config-error`**. Its *Docs* list what's wrong, and your other DAGs keep working.

---

## Cheat sheet

Each snippet goes in a pipeline file. YAML and JSON use the same keys
(`retries = 3` in HOCON is `retries: 3` in YAML).

| I want to… | Write |
|---|---|
| Run on a schedule | `dag { schedule = "@daily" }` · `"0 6 * * 1-5"` (cron) · `"30m"` · `null` (manual only) |
| Use my timezone | `dag { timezone = "Europe/London" }` |
| Run a shell command | `step = "echo hi"` |
| Call a Python function | `step { python_callable = "callables.common.log_message", op_kwargs { message = "hi" } }` |
| Run SQL | `step { sql = "SELECT 1", conn_id = "my_postgres" }` (create the connection in Admin → Connections) |
| Set the order | `dependencies = "a >> b >> c"` |
| Run tasks in parallel | `dependencies = "start >> [a, b, c] >> end"` |
| Retry on failure | `step { ..., retries = 3, retry_delay = "5m" }` (defaults for all tasks: `dag { default_args { ... } }`) |
| Time out a task | `step { ..., execution_timeout = "1h" }` |
| Make one task per item | `load { bash_command = "load [[t]]", foreach { items = [a, b, c], as = t } }` |
| Group tasks in the UI | `step { ..., group = extract }`, then use `extract` in dependencies |
| Pass a value per run | `dag { params { mode = "incremental" } }`, use `{{ params.mode }}`, override in *Trigger* |
| Use the run date | `{{ ds }}` (2026-12-01), `{{ ds_nodash }}`, `{{ data_interval_start }}` |
| Read an env variable | `"${env:MY_VAR}"` or `"${env:MY_VAR:default}"` |
| Run something even if upstream failed | `step { ..., trigger_rule = "all_done" }` |
| Choose a path at run time | `type = branch` (see `sales_daily.conf`) |
| Start another DAG | `step { trigger_dag_id = "other_dag" }` |
| Run when another DAG updates data | producer: `outlets = ["s3://b/x"]` · consumer: `dag { schedule { assets = ["s3://b/x"] } }` |
| Different settings in prod | `overrides { prod { dag { schedule = "@hourly" } } }` + `DAG_FACTORY_ENV=prod` |
| Turn a task or DAG off | `enabled = false` |
| Use an operator that isn't built in | `step { operator = "airflow.providers.x.operators.y.SomeOperator", ... }` |

`python dagctl.py types` lists every built-in task type with an example.
Shared settings for every pipeline (owner, retries, start date, alerts) live in `pipelines/_defaults.conf`.

### Writing your own Python

Put functions in `include/callables/`, for example `include/callables/sales.py`:

```python
def clean_orders(day: str, **context):
    ...
```

```hocon
clean { python_callable = "callables.sales.clean_orders", op_kwargs { day = "{{ ds }}" } }
```

After adding a **new** `.py` file, run `python dagctl.py restart` once. Edits to existing files are picked up automatically.

### Examples to copy from

| File | Shows |
|---|---|
| `pipelines/hello_world.conf` | The minimum: three tasks in a line |
| `pipelines/sales_daily.conf` | Groups, loops, a skip gate, branching, params, assets, prod overrides |
| `pipelines/customer_ingest.json` | JSON format, loops over objects, run-time mapping, triggering a DAG |
| `pipelines/finance/regional_reports.conf` | One file making three DAGs, started by data updates |

### Editor autocomplete

Open the folder in VS Code and accept the recommended extensions. YAML and JSON pipelines then get
autocomplete, hover help and red squiggles as you type.

---

## dagctl commands

| `python dagctl.py …` | |
|---|---|
| `setup` | First-time install and start (what `start.bat` / `start.sh` run) |
| `up` / `down` | Start / stop Airflow (run history is kept) |
| `status` | Are the containers and the UI up? |
| `new NAME` | New pipeline from a starter (`-t etl`, `-f yaml\|json`) |
| `validate [FILE]` | Check every config, or one file |
| `run DAG_ID` | Run a DAG once now and print the logs (`--conf '{"mode": "full"}'`) |
| `show [DAG_ID]` | Print the tasks and links Airflow will build |
| `render DAG_ID` | Print the final config after defaults and overrides are merged |
| `types` | Task types and the keys they need |
| `logs [service] [-f]` | Logs, default: the DAG processor, where parse problems appear |
| `restart [--build]` | Restart, or rebuild after editing `requirements.txt` |
| `test` | Run the test suite |
| `shell` | Shell inside the Airflow container |
| `package` | Clean ZIP of the project in `dist/` (no `.env`, logs or caches) |
| `reset` | Delete the Airflow database and start fresh (pipeline files are kept) |

---

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Docker is installed but not running` | Start Docker Desktop and wait for "Engine running" |
| `setup` waits forever / containers restart | Give Docker Desktop 4 GB+ memory, then `python dagctl.py logs airflow-init` |
| Port 8080 already in use | `AIRFLOW_PORT=8081` in `.env`, then `python dagctl.py up` |
| DAG missing in the UI | `python dagctl.py validate`, then `python dagctl.py logs`. Files starting with `_` are skipped on purpose |
| DAG tagged `config-error` | Open its *Docs*: every problem is listed with the task name |
| `Operator for 'x' is not installed` | Add the provider to `requirements.txt`, then `python dagctl.py restart --build` |
| `Cannot import module 'callables.x'` | New file in `include/callables/`? Run `python dagctl.py restart` |
| Branch skips everything | The branch function must return the full task_id, **with the group prefix** (`load.full_load`) |
| `TemplateNotFound` for a `.sh` command | Airflow treats a command ending in `.sh` as a template file: add a space at the end (`"bash /path/run.sh "`) |
| Edits not picked up | Wait 30 s. Check the file name doesn't start with `_` and ends in `.conf`, `.yaml`, `.yml` or `.json` |
| Permission errors on `logs/` (Linux) | Set `AIRFLOW_UID` in `.env` to the output of `id -u` (`setup` does this for you) |
| `docker compose` error about `env_file` / `required` | Your Compose is older than 2.24: update Docker Desktop, or run `start` once so `.env` exists |
| Image build fails downloading packages | Behind a proxy: set it in Docker Desktop → Settings → Resources → Proxies. If raw.githubusercontent.com is blocked: `docker compose build --build-arg AIRFLOW_CONSTRAINTS=` |
| Start over completely | `python dagctl.py reset`, then `python dagctl.py setup` |

---

## Project layout

```
├── start.bat / start.sh       ← start Airflow (stop.bat / stop.sh to stop)
├── dagctl.py                  ← the helper: setup, new, validate, run, package ...
├── pipelines/                 ← YOUR PIPELINES LIVE HERE
│   ├── _defaults.conf         shared defaults for every pipeline
│   └── *.conf | *.yaml | *.json
├── include/
│   ├── callables/             your Python functions, referenced from configs
│   └── dag_factory/           the engine (loader → normalize → validator → builder) + starters/
├── dags/config_driven_dags.py the only DAG file; never needs editing
├── schema/                    JSON Schema for editor autocomplete
├── tests/                     validates and builds every pipeline (runs in CI)
├── docs/reference.md          every config option
├── docker-compose.yaml        Airflow 3.4 + Postgres, LocalExecutor (Docker Desktop friendly)
├── Dockerfile / requirements.txt   add providers in requirements.txt
└── .env.example               settings (port, login, environment)
```

How it works: `dags/config_driven_dags.py` is the only file Airflow parses. It reads every config in
`pipelines/`, merges in `_defaults.conf`, validates it and builds one DAG per pipeline. For every option see
**[docs/reference.md](docs/reference.md)**.
