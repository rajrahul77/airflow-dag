"""
Finds pipeline config files and turns them into plain dict specs. No Airflow import here,
so this runs in CI, in pre-commit hooks, or on a laptop without Airflow installed.

Supported formats:  .conf / .hocon (HOCON),  .json,  .yaml / .yml

Resolution order for every DAG spec (later wins):
    1. pipelines/_defaults.{conf,json,yaml}      shared defaults for every pipeline
    2. file-level keys (when a file defines several DAGs under `dags { ... }`)
    3. the DAG's own spec
    4. overrides.<DAG_FACTORY_ENV>               per-environment tweaks (dev / qa / prod ...)
    5. ${env:VAR} / ${env:VAR:default}           environment variable substitution
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from dag_factory.utils import deep_merge, substitute_env, to_plain

log = logging.getLogger(__name__)

SUPPORTED_EXTENSIONS = {".conf", ".hocon", ".json", ".yaml", ".yml"}
DEFAULTS_BASENAME = "_defaults"


@dataclass
class PipelineSpec:
    source: Path
    name: str                          # dag_id if known, else a name derived from the file
    spec: dict | None = None           # fully merged spec, None if loading failed
    error: str | None = None           # load-time error message
    extras: dict[str, Any] = field(default_factory=dict)

    @property
    def dag_id(self) -> str:
        if self.spec:
            return str(self.spec.get("dag", {}).get("dag_id") or self.name)
        return self.name


def default_config_dir() -> Path:
    env_dir = os.environ.get("DAG_FACTORY_CONFIG_DIR")
    if env_dir:
        return Path(env_dir)
    # Docker layout: /opt/airflow/include/dag_factory/loader.py -> /opt/airflow/pipelines
    return Path(__file__).resolve().parents[2] / "pipelines"


def current_env() -> str:
    return os.environ.get("DAG_FACTORY_ENV", "dev")


# --------------------------------------------------------------------------- #
# Parsing
# --------------------------------------------------------------------------- #


def parse_file(path: Path) -> dict:
    suffix = path.suffix.lower()
    if suffix in {".conf", ".hocon"}:
        from pyhocon import ConfigFactory

        tree = ConfigFactory.parse_file(str(path), resolve=True)
        return to_plain(tree.as_plain_ordered_dict())
    if suffix == ".json":
        with open(path, encoding="utf-8") as fh:
            return to_plain(json.load(fh))
    if suffix in {".yaml", ".yml"}:
        import yaml

        with open(path, encoding="utf-8") as fh:
            return to_plain(yaml.safe_load(fh) or {})
    raise ValueError(f"Unsupported config format: {path.suffix}")


def load_defaults(config_dir: Path) -> dict:
    for ext in (".conf", ".hocon", ".json", ".yaml", ".yml"):
        candidate = config_dir / f"{DEFAULTS_BASENAME}{ext}"
        if candidate.exists():
            return parse_file(candidate)
    return {}


def discover_files(config_dir: Path) -> list[Path]:
    files = []
    for path in sorted(config_dir.rglob("*")):
        if not path.is_file() or path.suffix.lower() not in SUPPORTED_EXTENSIONS:
            continue
        rel_parts = path.relative_to(config_dir).parts
        # Skip _defaults, _shared/, .hidden files and folders
        if any(part.startswith(("_", ".")) for part in rel_parts):
            continue
        files.append(path)
    return files


# --------------------------------------------------------------------------- #
# Merging
# --------------------------------------------------------------------------- #


def merge_spec(defaults: dict, file_level: dict, dag_spec: dict, env: str) -> dict:
    merged = deep_merge(defaults, file_level)
    merged = deep_merge(merged, dag_spec)

    # Tags accumulate instead of replacing.
    tags: list = []
    for layer in (defaults, file_level, dag_spec):
        for tag in (layer.get("dag", {}) or {}).get("tags", []) or []:
            if tag not in tags:
                tags.append(tag)
    if tags:
        merged.setdefault("dag", {})["tags"] = tags

    overrides = merged.pop("overrides", {}) or {}
    if env in overrides:
        merged = deep_merge(merged, overrides[env])
    return substitute_env(merged)


def load_pipeline_specs(config_dir: str | Path | None = None, env: str | None = None) -> list[PipelineSpec]:
    config_dir = Path(config_dir) if config_dir else default_config_dir()
    env = env or current_env()
    if not config_dir.exists():
        log.warning("dag_factory: config dir %s does not exist; no DAGs generated", config_dir)
        return []

    try:
        defaults = load_defaults(config_dir)
    except Exception as exc:  # noqa: BLE001
        return [PipelineSpec(source=config_dir / DEFAULTS_BASENAME, name="dag_factory_defaults", error=f"Cannot parse defaults: {exc}")]

    results: list[PipelineSpec] = []
    for path in discover_files(config_dir):
        fallback_name = path.relative_to(config_dir).with_suffix("").as_posix().replace("/", "__")
        try:
            raw = parse_file(path)
        except Exception as exc:  # noqa: BLE001
            results.append(PipelineSpec(source=path, name=fallback_name, error=f"Cannot parse file: {exc}"))
            continue

        if "dags" in raw:  # one file -> many DAGs
            file_level = {k: v for k, v in raw.items() if k != "dags"}
            entries = raw["dags"]
            if isinstance(entries, list):
                entries = {str(e.get("dag", {}).get("dag_id", f"{fallback_name}_{i}")): e for i, e in enumerate(entries)}
            for key, dag_spec in entries.items():
                results.append(_finalise(path, key, defaults, file_level, dag_spec or {}, env))
        else:
            results.append(_finalise(path, fallback_name, defaults, {}, raw, env))
    return results


def _finalise(path: Path, name: str, defaults: dict, file_level: dict, dag_spec: dict, env: str) -> PipelineSpec:
    try:
        merged = merge_spec(defaults, file_level, dag_spec, env)
        merged.setdefault("dag", {}).setdefault("dag_id", name)
        return PipelineSpec(source=path, name=str(merged["dag"]["dag_id"]), spec=merged)
    except Exception as exc:  # noqa: BLE001
        return PipelineSpec(source=path, name=name, error=str(exc))
