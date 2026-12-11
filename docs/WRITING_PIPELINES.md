# Writing pipeline files: a practical guide

This guide teaches you to write `.conf` pipeline files, from your first three-task pipeline to loops, branching
and reusable building blocks. Each section builds on the one before, so read it top to bottom once, then use it as
a reference.

**Contents**

1. [How a file becomes a DAG](#1-how-a-file-becomes-a-dag)
2. [HOCON syntax in 5 minutes](#2-hocon-syntax-in-5-minutes)
3. [The shape of a pipeline file](#3-the-shape-of-a-pipeline-file)
4. [The `dag` block: when and how it runs](#4-the-dag-block-when-and-how-it-runs)
5. [Tasks: what each step does](#5-tasks-what-each-step-does)
6. [Order: dependencies](#6-order-dependencies)
7. [Values known at run time: dates, params, variables](#7-values-known-at-run-time-dates-params-variables)
8. [Writing your own Python functions](#8-writing-your-own-python-functions)
9. [Avoid repeating yourself](#9-avoid-repeating-yourself)
10. [Loops and groups](#10-loops-and-groups)
11. [Choosing a path: branch and skip](#11-choosing-a-path-branch-and-skip)
12. [Connecting DAGs together](#12-connecting-dags-together)
13. [dev / prod differences and several DAGs per file](#13-dev--prod-differences-and-several-dags-per-file)
14. [Check, debug, fix](#14-check-debug-fix)
15. [Best-practice checklist](#15-best-practice-checklist)
16. [A complete real-world example](#16-a-complete-real-world-example)

---

## 1. How a file becomes a DAG

- Put the file in the **`pipelines/`** folder (sub-folders are fine). It can be `.conf`, `.yaml`, `.yml` or `.json`.
- About **30 seconds** after you save, the DAG appears in the Airflow UI. It starts **paused**: click the toggle,
  then **Trigger** (▶).
- **The DAG name** is the file name: `pipelines/orders.conf` → `orders`.
  In a sub-folder the folder is added in front: `pipelines/finance/orders.conf` → `finance__orders`.
  To choose the name yourself, set `dag_id` in the `dag` block.
- Files and folders whose names start with **`_`** are never turned into DAGs. `_defaults.conf` holds settings
  shared by every pipeline.
- **Check before you look in the UI:**

  ```bash
  docker compose exec airflow-scheduler python -m dag_factory.cli validate
  ```

- A broken file still shows up in the UI, as a red DAG tagged **`config-error`**. Its *Docs* tab shows what's wrong.
  Your other DAGs keep working.

---

## 2. HOCON syntax in 5 minutes

HOCON is JSON made friendlier: fewer quotes and commas, plus comments. These are the rules you'll use daily.

```hocon
# A comment. // also works.

name = "value"            # key = value
name : "value"            # ':' works too
retries = 3               # numbers, true / false and null need no quotes

settings {                # an object: '=' before '{' is optional
  owner = "data-team"
  retries = 2
}
settings.owner = "data-team"   # same thing, written as a dotted path

tags = ["sales", "daily"] # a list
tags = [sales, daily]     # simple words may skip quotes

a = 1, b = 2              # commas are optional at the end of a line, needed on one line

sql = """
SELECT *
FROM orders
WHERE day = '{{ ds }}'
"""                       # triple quotes = a multi-line string; nothing inside needs escaping
```

### The one rule that causes most errors: when to quote

**Always put a value in double quotes if it contains anything other than letters, digits, `_`, `-` and `.`.**
That includes `@ : { } [ ] , = + # $ ? ! * & / \` and spaces at the ends.

| Wrong | Right | Why |
|---|---|---|
| `schedule = @daily` | `schedule = "@daily"` | `@` is special |
| `schedule = 0 2 * * *` | `schedule = "0 2 * * *"` | `*` and spaces |
| `bash_command = echo {{ ds }}` | `bash_command = "echo {{ ds }}"` | `{ }` start an object |
| `path = s3://bucket/x` | `path = "s3://bucket/x"` | `:` and `/` |
| `python_callable = callables.common.log_message` | `python_callable = "callables.common.log_message"` | works unquoted, but quoting is safer: always quote |

**Habit:** quote every string value. Leave only numbers and `true` / `false` / `null` unquoted.

### Quotes inside quotes

```hocon
bash_command = "echo 'single quotes are fine inside double quotes'"
bash_command = "echo \"escaped double quotes\""
bash_command = """echo "no escaping needed" in triple quotes"""
```

### Re-using a value

A key at the top of the file can be reused anywhere with `${...}`, **outside** quotes:

```hocon
bucket = "s3://acme-data"

tasks {
  upload { bash_command = "aws s3 cp out.csv "${bucket}"/daily/" }  # quote the text parts, not ${bucket}
}
```

`"${bucket}/daily"` (everything inside the quotes) does **not** substitute. Close the quotes around `${...}`.

---

## 3. The shape of a pipeline file

A pipeline needs **tasks**. Everything else is optional.

```hocon
# pipelines/my_first.conf
dag {                                   # WHEN and HOW the DAG runs
  description = "My first pipeline"
  schedule = "@daily"
}

tasks {                                 # WHAT runs: one entry per step
  extract   = "echo extracting {{ ds }}"
  transform = "echo transforming"
  load      = "echo loading"
}

dependencies = "extract >> transform >> load"   # IN WHAT ORDER
```

The three parts are always `dag { }`, **`tasks { }`** (with an **s**) and `dependencies`. Other top-level blocks
come up later: `task_defaults`, `task_templates`, `task_groups`, `overrides` and `dags`.

---

## 4. The `dag` block: when and how it runs

```hocon
dag {
  dag_id = "orders_daily"              # optional: defaults to the file name
  description = "Load orders into the warehouse"
  schedule = "0 6 * * *"               # see the table below
  timezone = "Asia/Kolkata"            # schedule and dates use this zone (default UTC)
  start_date = "2026-12-01"            # optional: _defaults.conf supplies one
  catchup = false                      # don't back-fill runs for past dates (the default)
  max_active_runs = 1                  # one run at a time (the default)
  tags = ["orders", "warehouse"]       # filters in the UI
  dagrun_timeout = "3h"                # fail a run that takes longer than this

  default_args {                       # applied to every task in this DAG
    owner = "orders-team"
    retries = 3
    retry_delay = "5m"
    execution_timeout = "1h"
  }

  params {                             # values you can change when you trigger a run
    load_mode = "incremental"
  }
}
```

### Schedules

| You want | Write |
|---|---|
| Every day at midnight | `schedule = "@daily"` |
| Every hour | `schedule = "@hourly"` |
| 06:30 on weekdays | `schedule = "30 6 * * 1-5"` |
| Every 15 minutes | `schedule = "15m"` (or `"*/15 * * * *"`) |
| First day of the month, 02:00 | `schedule = "0 2 1 * *"` |
| Only when someone triggers it | `schedule = null` |
| When another DAG updates some data | `schedule { assets = ["s3://bucket/path"] }` (see section 12) |

Cron format is `minute hour day-of-month month day-of-week`. https://crontab.guru helps you check one.

### Durations

Anywhere a duration is expected (`retry_delay`, `execution_timeout`, `dagrun_timeout`) you can write
`"30s"`, `"5m"`, `"1h30m"` or `"2d"`.

**Airflow 2 habits:** `schedule_interval` is now `schedule`, and `concurrency` is now `max_active_tasks`.
`validate` tells you if you use the old names.

---

## 5. Tasks: what each step does

The key is the **task name**. Use letters, digits and `_`, for example `load_orders`. Each task is one of these kinds.

### Shell command

```hocon
tasks {
  say_hi = "echo hello"                                    # short form: a string is a shell command
  backup {                                                 # long form, when you need settings
    bash_command = "pg_dump mydb > /tmp/backup_{{ ds_nodash }}.sql"
    retries = 5
    execution_timeout = "30m"
  }
  report {
    bash_command = """
      set -e
      echo "Building report for {{ ds }}"
      python /opt/airflow/include/scripts/report.py --day {{ ds }}
    """
  }
}
```

> **Gotcha:** if a command **ends with `.sh`**, Airflow looks for a template file of that name and fails with
> `TemplateNotFound`. Add a space at the end: `bash_command = "bash /opt/scripts/run.sh "`.

### Python function

```hocon
clean_orders {
  python_callable = "callables.common.log_message"       # module.function inside include/
  op_kwargs { message = "cleaning orders for {{ ds }}" } # the function's arguments, by name
}
```

Writing the function itself is covered in section 8.

### SQL

```hocon
refresh_summary {
  sql = "CALL refresh_daily_summary('{{ ds }}')"
  conn_id = "warehouse"        # an Airflow Connection: create it in the UI under Admin → Connections
}
```

`sql` can also be a list of statements, or a `""" ... """` block.

### Empty marker task

```hocon
start { }       # does nothing; useful as a clear start / end / join point
```

### Other built-in types: set `type`

`type` is filled in for you when the task has `bash_command` (bash), `python_callable` (python), `sql` (sql) or
`trigger_dag_id` (trigger_dag). The kinds below need an explicit `type`.

| `type` | What it does | Main keys |
|---|---|---|
| `branch` | Picks which downstream task runs | `python_callable` (section 11) |
| `short_circuit` | Skips everything downstream when the function returns False | `python_callable` |
| `sql_check` | Fails when the query's first row has a false / 0 value | `sql`, `conn_id` |
| `http` | Calls an HTTP API | `http_conn_id`, `endpoint`, `method` |
| `file_sensor` | Waits until a file exists | `filepath`, `poke_interval`, `timeout` |
| `sql_sensor` | Waits until a query returns a truthy row | `conn_id`, `sql` |
| `http_sensor` | Waits until an endpoint answers | `http_conn_id`, `endpoint` |
| `external_task_sensor` | Waits for a task in another DAG | `external_dag_id`, `external_task_id` |

```hocon
wait_for_file {
  type = file_sensor
  filepath = "/data/incoming/orders_{{ ds_nodash }}.csv"
  poke_interval = 60          # check every 60 seconds (sensor times are plain seconds)
  timeout = 7200              # give up after 2 hours
  mode = "reschedule"         # free the worker slot between checks
}
```

> **One-time setup for `file_sensor`:** it needs an Airflow connection named `fs_default`. Without it the
> sensor fails with `conn_id 'fs_default' isn't defined`. Create it once:
>
> ```bash
> docker compose exec airflow-scheduler airflow connections add fs_default --conn-type fs
> ```
>
> The path must exist **inside the Airflow containers**. Your project folders are visible there under
> `/opt/airflow/` (for example `/opt/airflow/include/...`). Other folders need a volume in `docker-compose.yaml`.

### Any other Airflow operator

Give its full class path. Every other key is passed to it as an argument:

```hocon
copy_to_s3 {
  operator = "airflow.providers.amazon.aws.transfers.local_to_s3.LocalFilesystemToS3Operator"
  filename = "/tmp/out.csv"
  dest_key = "s3://acme/out/{{ ds }}.csv"
  aws_conn_id = "aws_default"
}
```

Add the provider package (here `apache-airflow-providers-amazon`) to `requirements.txt`, then run
`docker compose build` and `docker compose up -d`.

### Settings any task can have

```hocon
some_task {
  bash_command = "..."
  retries = 3                       # overrides default_args for this task
  retry_delay = "2m"
  execution_timeout = "45m"
  trigger_rule = "all_done"         # when to run; see section 6
  pool = "warehouse_pool"           # limit how many tasks hit one system at once
  description = "Shown in the UI as the task's docs"
  enabled = false                   # switch the task off; its dependency links go with it
}
```

---

## 6. Order: dependencies

The clearest way is one `dependencies` line that reads like the flow:

```hocon
dependencies = "start >> extract >> transform >> load >> end"
```

**Parallel steps** go in `[ ]`:

```hocon
dependencies = "start >> [extract_orders, extract_customers, extract_products] >> transform >> end"
```

This means start first, then the three extracts at the same time, then transform once **all three** have finished.

**Several chains** go in a list, which suits flows that split and rejoin:

```hocon
dependencies = [
  "start >> [orders, customers]",
  "orders >> orders_quality_check",
  "[orders_quality_check, customers] >> publish"
]
```

Alternatively, write it on the task with `upstream`:

```hocon
tasks {
  extract = "echo e"
  load { bash_command = "echo l", upstream = [extract] }
}
```

Pick one style per file. A `dependencies` line is easier to read in one glance.

### Trigger rules: run even if something failed

By default a task runs only if **all** its upstream tasks succeeded. Change that with `trigger_rule`:

| `trigger_rule` | Runs when |
|---|---|
| `all_success` (default) | every upstream task succeeded |
| `all_done` | every upstream task finished, in any state. Use for cleanup or notify steps |
| `one_failed` | at least one upstream task failed. Use for alert steps |
| `none_failed_min_one_success` | nothing failed and at least one succeeded. Use **after a branch** |

```hocon
cleanup { bash_command = "rm -rf /tmp/work_{{ ds_nodash }}", trigger_rule = "all_done" }
```

---

## 7. Values known at run time: dates, params, variables

Text inside `{{ }}` is filled in by Airflow **when the task runs**. It works in commands, SQL and `op_kwargs`.
It must always be inside a quoted string.

| Write | You get (example) |
|---|---|
| `{{ ds }}` | `2026-12-11`, the date this run is for |
| `{{ ds_nodash }}` | `20261211` |
| `{{ macros.ds_add(ds, -1) }}` | `2026-12-10` (yesterday relative to the run) |
| `{{ data_interval_start }}` / `{{ data_interval_end }}` | the start and end of the period the run covers |
| `{{ logical_date.strftime('%Y/%m') }}` | `2026/12` |
| `{{ run_id }}` | the run's unique id |
| `{{ params.load_mode }}` | a value from `dag { params { } }`, changeable when triggering |
| `{{ var.value.target_schema }}` | an Airflow Variable (Admin → Variables) |
| `{{ conn.warehouse.host }}` | a field of an Airflow Connection |

### Params: one DAG, different behaviour per run

```hocon
dag {
  schedule = "@daily"
  params { load_mode = "incremental", days_back = 1 }
}
tasks {
  load = "echo mode={{ params.load_mode }} days={{ params.days_back }}"
}
```

Scheduled runs use these defaults. Click **Trigger** in the UI and you can change them for that run.

### Environment variables (read when the DAG is loaded)

```hocon
bash_command = "echo deploying to ${env:DEPLOY_ENV:local}"   # ${env:NAME:default}; inside quotes is fine
```

### Secrets

**Never put passwords or keys in pipeline files.** Store them in Airflow **Connections** (`conn_id = "..."`) or
**Variables** (`{{ var.value.x }}`). They are read at run time and stay out of your files.

---

## 8. Writing your own Python functions

1. Create a file in **`include/callables/`**, for example `include/callables/orders.py`:

   ```python
   import logging

   log = logging.getLogger(__name__)


   def clean_orders(day: str, min_amount: int = 0, **context):
       """Arguments come from op_kwargs; **context receives Airflow's run info."""
       log.info("Cleaning orders for %s (min amount %s)", day, min_amount)
       # ... your code ...
       return 42                       # the return value is saved (XCom), visible in the UI
   ```

2. Use it from any pipeline:

   ```hocon
   clean {
     python_callable = "callables.orders.clean_orders"
     op_kwargs { day = "{{ ds }}", min_amount = 100 }
   }
   ```

3. After creating a **new** `.py` file, restart the DAG processor once. Edits to existing files are picked up automatically:

   ```bash
   docker compose restart airflow-dag-processor airflow-scheduler
   ```

**Tips**

- Always end the signature with `**context`, so the function accepts Airflow's extra run information.
- Values filled in from `{{ }}` arrive as **text**. Convert them in the function: `int(days_back)`.
- Keep functions generic and drive them with `op_kwargs`. Then one function serves many pipelines.
- Keep return values small (ids, counts, file paths), not whole datasets.

---

## 9. Avoid repeating yourself

There are four tools for this, from widest reach to narrowest.

**`pipelines/_defaults.conf`** is merged under **every** pipeline. Put team-wide settings here: owner, retries,
alert callback, start date. A pipeline only overrides what it needs to.

**`task_defaults`** applies to every task in **one file**:

```hocon
task_defaults { retries = 4, pool = "warehouse_pool" }
```

**`task_templates`** are named presets that a task picks with `template = name`. The task's own keys win:

```hocon
task_templates {
  warehouse_sql { type = sql, conn_id = "warehouse", retries = 3, pool = "warehouse_pool" }
}
tasks {
  load_orders    { template = warehouse_sql, sql = "CALL load_orders('{{ ds }}')" }
  load_customers { template = warehouse_sql, sql = "CALL load_customers('{{ ds }}')" }
}
```

Templates shared across files can go in `_defaults.conf` under `task_templates`.
Two already exist: `shell_step` and `log_step`.

**HOCON variables** reuse plain values inside a file:

```hocon
tables = ["orders", "customers", "payments"]
schema = "analytics"
```

Use them as `${tables}`, `${schema}` (outside quotes, see section 2).

---

## 10. Loops and groups

### `foreach`: one task per item

```hocon
tables = ["orders", "customers", "payments"]

tasks {
  extract {
    foreach { items = ${tables}, as = table }
    bash_command = "echo extracting [[table]] for {{ ds }}"
  }
}
```

This creates `extract__orders`, `extract__customers` and `extract__payments`.

- **`[[table]]`** is replaced when the DAG is **built** (with the loop value). **`{{ ds }}`** is filled in when it **runs**.
- In dependencies, `extract` stands for **all** generated tasks: `"start >> extract >> load"`.
- Items can be objects. Then use `[[src.name]]`, `[[src.conn]]` and so on:

```hocon
pull {
  foreach {
    as = src
    items = [
      { name = "crm", conn = "crm_db" }
      { name = "web", conn = "web_db" }
    ]
  }
  sql = "SELECT * FROM [[src.name]].events WHERE day = '{{ ds }}'"
  conn_id = "[[src.conn]]"
}
```

### Groups: tidy the UI

Add `group = name` to tasks. They collapse into one box in the Graph view, and the group name works in dependencies:

```hocon
tasks {
  start { }
  extract_orders    { bash_command = "echo eo", group = extract }
  extract_customers { bash_command = "echo ec", group = extract }
  build_facts       { bash_command = "echo bf", group = transform }
  done { }
}
dependencies = "start >> extract >> transform >> done"
```

- **A group and a task can't share a name.** That's why the tasks above are `extract_orders`, not `extract`.
- Inside a group, the real task id gets the group name in front: `extract.extract_orders`. You'll see this in the
  UI and you need it for branching (section 11).
- To add a tooltip or nest groups, declare them: `task_groups { load { tooltip = "Warehouse loads" } }`.
  For a nested group, add `parent = load`.

---

## 11. Choosing a path: branch and skip

### Branch: run one of several paths

```hocon
dag {
  schedule = "@daily"
  params { load_mode = "incremental" }
}

tasks {
  choose {
    type = branch
    python_callable = "callables.common.choose_branch"
    op_kwargs {
      mode = "{{ params.load_mode }}"
      full_task = "full_load"                # return the task id(s) to run
      incremental_task = "incremental_load"
    }
  }
  full_load        = "echo full reload"
  incremental_load = "echo merge changes"
  publish {
    bash_command = "echo publish"
    trigger_rule = "none_failed_min_one_success"   # REQUIRED after a branch, or publish is skipped
  }
}

dependencies = "choose >> [full_load, incremental_load] >> publish"
```

The branch function returns the **full task id**. If the target is in a group, include the group: `"load.full_load"`.

### Short-circuit: stop early when there's nothing to do

```hocon
gate {
  type = short_circuit
  python_callable = "callables.common.check_threshold"
  op_kwargs { value = 5000, minimum = 100 }    # returns False -> every task after gate is skipped
}
```

---

## 12. Connecting DAGs together

**Start another DAG:**

```hocon
kick_reporting {
  trigger_dag_id = "regional_reports"
  conf { region = "EMEA" }              # arrives as params / dag_run.conf in that DAG
  wait_for_completion = false
}
```

**Run when data is ready (assets).** The producer marks the data as updated:

```hocon
publish { bash_command = "echo done", outlets = ["s3://warehouse/sales/fact_sales"] }
```

The consumer runs every time that happens, with no clock schedule:

```hocon
dag { schedule { assets = ["s3://warehouse/sales/fact_sales"] } }
```

With several assets, use `mode = any` to run when any one of them updates (the default `all` waits for all of them).
The URI is just a name; nothing is read from it.

---

## 13. dev / prod differences and several DAGs per file

**Per-environment settings.** `overrides.<env>` applies when the `DAG_FACTORY_ENV` setting in `.env` has that
value (default `dev`):

```hocon
dag { schedule = "@daily" }

overrides {
  prod {
    dag { schedule = "0 1 * * *", default_args { retries = 5 } }
  }
}
```

**Several similar DAGs from one file.** Keys outside `dags { }` are shared; each entry adds its own:

```hocon
dag { schedule = "@daily", tags = ["regional"] }
tasks { report = "echo report for {{ params.region }}" }

dags {
  report_apac { dag { params { region = "APAC" }, timezone = "Asia/Kolkata" } }
  report_emea { dag { params { region = "EMEA" }, timezone = "Europe/London" } }
}
```

---

## 14. Check, debug, fix

| Command | Use it to |
|---|---|
| `docker compose exec airflow-scheduler python -m dag_factory.cli validate` | Check every file; errors name the task and suggest fixes |
| `docker compose exec airflow-scheduler python -m dag_factory.cli show my_dag` | See the tasks and links Airflow will build |
| `docker compose exec airflow-scheduler python -m dag_factory.cli render my_dag` | See the final config after `_defaults`, templates and overrides are merged |
| `docker compose exec airflow-scheduler airflow dags test my_dag` | Run the whole DAG once in the terminal, with every task's log |

### Errors you'll meet, and the fix

| Message | Fix |
|---|---|
| `Expected '}', found '@'` (or another character) | A value with special characters isn't quoted. See the **line:col** in the message |
| `No tasks defined: add a tasks { ... } block` | You wrote `task {`; it's `tasks {` |
| `unknown key 'upsteam'. Did you mean 'upstream'?` | A typo: use the suggestion |
| `Dependency refers to unknown task or group 'x'` | A name in `dependencies` doesn't match a task, or the task has `enabled = false` |
| `'x' is used both as a task name and a task group name` | Rename the task or the group |
| `cannot tell what kind of task this is` | Add `bash_command`, `python_callable`, `sql` … or a `type` |
| `type 'branch' needs python_callable` | A required key is missing for that type |
| `Dependency cycle: a >> b >> a` | Two tasks wait for each other: remove one link |
| `Cannot import module 'callables.x'` | Wrong path, or a new `.py` file: restart the DAG processor (section 8) |
| `conn_id 'fs_default' isn't defined` | Create the connection once (see `file_sensor` in section 5) |
| Branch skips everything | Return the full task id with the group prefix, and use `none_failed_min_one_success` after it |
| DAG doesn't appear | Wait 30 s, run `validate`, check the file name doesn't start with `_` and is inside `pipelines/` |

---

## 15. Best-practice checklist

- **One business process per file**, with a file name that describes it: `orders_to_warehouse.conf`, not `test2.conf`.
- **Quote every string.**
- **Name tasks as actions:** `extract_orders`, `load_fact_sales`, `notify_team`.
- **Write the flow in one `dependencies` line** near the bottom, so the whole pipeline is readable in one glance.
- **Add a `description`** to the DAG, and to any task whose purpose isn't obvious from its name.
- **Set retries and timeouts** in `_defaults.conf` or `default_args`. Override them on the tasks that need more.
- **Make tasks safe to re-run** (idempotent). A retry or a manual re-run of the same date must not duplicate data.
  Use `{{ ds }}` to target exactly that day's data.
- **Use `{{ ds }}`, never "today"**. Re-running last Tuesday should process last Tuesday.
- **No secrets in files.** Use Connections and Variables.
- **Repeat yourself twice, then template it:** use `foreach`, `task_templates` or a shared Python function.
- **Keep logic in Python, wiring in config.** Anything more than a one-line command belongs in `include/callables/`.
- **Run `validate` after every edit.** It takes a second and catches most mistakes before Airflow sees them.

---

## 16. A complete real-world example

Daily orders pipeline. It waits for the day's file, loads three tables in parallel, checks the result, builds a
summary in full or incremental mode, then tells downstream DAGs the data is ready. Cleanup runs even when
something failed.

```hocon
# pipelines/orders_daily.conf
dag {
  description = "Daily orders: wait for file -> load tables -> check -> build summary -> publish"
  schedule = "30 5 * * *"                    # 05:30 every day
  timezone = "Asia/Kolkata"
  tags = ["orders", "warehouse"]
  dagrun_timeout = "4h"
  default_args { owner = "orders-team", retries = 3, retry_delay = "10m" }
  params { load_mode = "incremental" }       # trigger with {"load_mode": "full"} for a full rebuild
}

tables = ["orders", "order_items", "customers"]
landing = "/data/landing/orders"

task_templates {
  load_step { group = load, execution_timeout = "1h" }
}

tasks {
  wait_for_file {
    type = file_sensor
    filepath = ${landing}"/{{ ds_nodash }}/_SUCCESS"
    poke_interval = 120
    timeout = 10800
    mode = "reschedule"
  }

  load_table {
    template = load_step
    foreach { items = ${tables}, as = table }
    bash_command = "echo loading [[table]] from "${landing}"/{{ ds_nodash }}/[[table]].csv"
  }

  check_rows {
    type = short_circuit
    python_callable = "callables.common.check_threshold"
    op_kwargs { value = 5000, minimum = 100 }
    description = "Skip the rest when the day's load is suspiciously small"
  }

  choose_mode {
    type = branch
    python_callable = "callables.common.choose_branch"
    op_kwargs {
      mode = "{{ params.load_mode }}"
      full_task = "build.full_rebuild"
      incremental_task = "build.incremental_merge"
    }
  }
  full_rebuild      { bash_command = "echo rebuilding summary", group = build }
  incremental_merge { bash_command = "echo merging {{ ds }} into summary", group = build }

  publish {
    python_callable = "callables.common.log_message"
    op_kwargs { message = "orders summary ready for {{ ds }}" }
    trigger_rule = "none_failed_min_one_success"
    outlets = ["warehouse://orders/summary"]
  }

  cleanup {
    bash_command = "echo removing temp files for {{ ds_nodash }}"
    trigger_rule = "all_done"
  }
}

dependencies = [
  "wait_for_file >> load_table >> check_rows >> choose_mode >> build >> publish",
  "publish >> cleanup"
]
```

It uses a `file_sensor`, so create the `fs_default` connection first (section 5), and point `landing` at a folder
the containers can see.

Then check it and look at its shape:

```bash
docker compose exec airflow-scheduler python -m dag_factory.cli validate
```

```bash
docker compose exec airflow-scheduler python -m dag_factory.cli show orders_daily
```

For more examples, open `pipelines/sales_daily.conf`, `pipelines/customer_ingest.json` and
`pipelines/finance/regional_reports.conf`.
