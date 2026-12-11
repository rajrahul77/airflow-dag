"""Small, Airflow-free helpers shared by the loader, validator and builder."""

from __future__ import annotations

import copy
import difflib
import importlib
import os
import re
from datetime import timedelta
from typing import Any

# --------------------------------------------------------------------------- #
# Dict helpers
# --------------------------------------------------------------------------- #


def deep_merge(base: dict, override: dict) -> dict:
    """Return a new dict: `override` merged on top of `base` (nested dicts merge, everything else replaces)."""
    result = copy.deepcopy(base) if base else {}
    for key, value in (override or {}).items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = deep_merge(result[key], value)
        else:
            result[key] = copy.deepcopy(value)
    return result


def to_plain(obj: Any) -> Any:
    """Convert OrderedDict / ConfigTree / tuples into plain dicts and lists (keeps key order)."""
    if isinstance(obj, dict):
        return {str(k): to_plain(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [to_plain(v) for v in obj]
    return obj


# --------------------------------------------------------------------------- #
# Durations:  "30s", "5m", "1h30m", "2d", 300 (seconds)  ->  timedelta
# --------------------------------------------------------------------------- #

_DURATION_RE = re.compile(r"^\s*(?:(\d+)\s*d)?\s*(?:(\d+)\s*h)?\s*(?:(\d+)\s*m)?\s*(?:(\d+)\s*s)?\s*$", re.I)

# Keys whose values are always converted to timedelta when given as "5m"-style strings or numbers.
DURATION_KEYS = {
    "retry_delay",
    "max_retry_delay",
    "execution_timeout",
    "dagrun_timeout",
    "sla",
}


def parse_duration(value: Any) -> timedelta:
    if isinstance(value, timedelta):
        return value
    if isinstance(value, (int, float)):
        return timedelta(seconds=value)
    if isinstance(value, str):
        match = _DURATION_RE.match(value)
        if match and any(match.groups()):
            d, h, m, s = (int(g) if g else 0 for g in match.groups())
            return timedelta(days=d, hours=h, minutes=m, seconds=s)
    raise ValueError(f"Cannot parse duration {value!r}; use e.g. '30s', '5m', '1h30m', '2d' or seconds as a number")


def is_duration_string(value: Any) -> bool:
    return isinstance(value, str) and bool(_DURATION_RE.match(value)) and any(_DURATION_RE.match(value).groups())


# --------------------------------------------------------------------------- #
# Dotted-path imports:  "callables.sales.transform_orders"  ->  function object
# --------------------------------------------------------------------------- #


def import_string(path: str) -> Any:
    if not isinstance(path, str) or "." not in path:
        raise ImportError(f"{path!r} is not a dotted import path like 'package.module.attribute'")
    module_path, _, attr = path.rpartition(".")
    try:
        module = importlib.import_module(module_path)
    except ModuleNotFoundError as exc:
        raise ImportError(f"Cannot import module '{module_path}' (from '{path}'): {exc}") from exc
    try:
        return getattr(module, attr)
    except AttributeError as exc:
        raise ImportError(f"Module '{module_path}' has no attribute '{attr}'") from exc


# --------------------------------------------------------------------------- #
# Placeholders
#   [[item]] / [[item.field]]   -> foreach loop values (resolved by the builder)
#   ${env:NAME} / ${env:NAME:default}  -> environment variables (all formats, quoted strings)
# Jinja templates such as {{ ds }} are left untouched for Airflow to render at runtime.
# --------------------------------------------------------------------------- #

_ENV_RE = re.compile(r"\$\{env:([A-Za-z_][A-Za-z0-9_]*)(?::([^}]*))?\}")
_ITEM_RE = re.compile(r"\[\[\s*([A-Za-z_][A-Za-z0-9_]*)((?:\.[A-Za-z0-9_]+)*)\s*\]\]")


def substitute_env(obj: Any) -> Any:
    if isinstance(obj, str):

        def repl(match: re.Match) -> str:
            name, default = match.group(1), match.group(2)
            if name in os.environ:
                return os.environ[name]
            if default is not None:
                return default
            raise KeyError(f"Environment variable '{name}' is not set and no default was given (${{env:{name}:default}})")

        return _ENV_RE.sub(repl, obj)
    if isinstance(obj, dict):
        return {k: substitute_env(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [substitute_env(v) for v in obj]
    return obj


def substitute_item(obj: Any, var_name: str, item: Any) -> Any:
    """Replace [[var]] / [[var.key]] placeholders with values from a foreach item.

    If a string is exactly one placeholder, the raw value is returned (so lists/ints survive).
    """
    if isinstance(obj, str):
        whole = _ITEM_RE.fullmatch(obj.strip())
        if whole and whole.group(1) == var_name:
            return _lookup(item, whole.group(2), obj)

        def repl(match: re.Match) -> str:
            if match.group(1) != var_name:
                return match.group(0)
            return str(_lookup(item, match.group(2), match.group(0)))

        return _ITEM_RE.sub(repl, obj)
    if isinstance(obj, dict):
        return {substitute_item(k, var_name, item): substitute_item(v, var_name, item) for k, v in obj.items()}
    if isinstance(obj, list):
        return [substitute_item(v, var_name, item) for v in obj]
    return obj


def _lookup(item: Any, dotted: str, original: str) -> Any:
    value = item
    for part in [p for p in dotted.split(".") if p]:
        if isinstance(value, dict) and part in value:
            value = value[part]
        else:
            raise KeyError(f"Placeholder {original} refers to '{part}', which the foreach item {item!r} does not have")
    return value


def slug(value: Any) -> str:
    """Make a value safe for use inside a task_id."""
    return re.sub(r"[^A-Za-z0-9_\-]+", "_", str(value)).strip("_") or "item"


def did_you_mean(word: Any, choices, cutoff: float = 0.6) -> str:
    """Return ' Did you mean 'x'?' for the closest choice, or '' when nothing is close."""
    matches = difflib.get_close_matches(str(word), [str(c) for c in choices], n=1, cutoff=cutoff)
    return f". Did you mean '{matches[0]}'?" if matches else ""
