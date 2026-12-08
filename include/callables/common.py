"""Generic, parameter-driven callables. Configs pass everything through op_kwargs."""

from __future__ import annotations

import logging
import random

log = logging.getLogger(__name__)


def log_message(message: str, **_context) -> str:
    log.info(message)
    return message


def list_items(items: list, **_context) -> list:
    """Return a list for downstream dynamic task mapping (expand = { op_kwargs = "xcom:<this task>" })."""
    log.info("Emitting %d items for mapping", len(items))
    return items


def process_item(name: str, batch_size: int = 1000, **_context) -> dict:
    log.info("Processing %s in batches of %s", name, batch_size)
    return {"name": name, "rows": random.randint(100, 10_000)}


def choose_branch(mode: str, full_task: str, incremental_task: str, **_context) -> str:
    """Branch on a DAG param. Return the full task_id (include the group prefix, e.g. 'load.full_load')."""
    chosen = full_task if str(mode).lower() == "full" else incremental_task
    log.info("mode=%s -> %s", mode, chosen)
    return chosen


def check_threshold(value: int, minimum: int, **_context) -> bool:
    """For short_circuit tasks: returning False skips everything downstream."""
    ok = int(value) >= int(minimum)
    log.info("value=%s minimum=%s -> %s", value, minimum, "continue" if ok else "skip downstream")
    return ok


def notify_failure(context) -> None:
    """Example on_failure_callback. Replace the body with Slack / Teams / email."""
    ti = context.get("task_instance")
    log.error("Task failed: dag=%s task=%s run=%s", ti.dag_id if ti else "?", ti.task_id if ti else "?", context.get("run_id"))
