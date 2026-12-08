"""
Turns a merged pipeline spec into a flat, resolved graph:

    * task_defaults  ->  template  ->  task      (merged in that order)
    * foreach loops  ->  one task per item
    * enabled=false  ->  task dropped (and removed from dependency lists)
    * upstream / depends_on / top-level `dependencies` chains  ->  edge list

Pure Python (no Airflow import) so the validator can reuse it.
"""

from __future__ import annotations

import copy
import re
from dataclasses import dataclass, field
from typing import Any

from dag_factory.utils import deep_merge, slug, substitute_item

NAME_RE = re.compile(r"^[A-Za-z0-9_\-]+$")

# Keys the factory consumes; everything else on a task is passed to the operator as a kwarg.
RESERVED_TASK_KEYS = {
    "type", "operator", "group", "upstream", "depends_on", "foreach", "template",
    "expand", "enabled", "task_id", "description",
}


class ConfigError(Exception):
    def __init__(self, errors: list[str]):
        self.errors = errors
        super().__init__("; ".join(errors))


@dataclass
class TaskNode:
    name: str                       # final task name (unique in the DAG)
    base: str                       # config key it came from (same as name unless foreach)
    config: dict                    # merged config, reserved keys still present
    upstream_refs: list[str] = field(default_factory=list)


@dataclass
class Pipeline:
    dag: dict
    tasks: dict[str, TaskNode]                  # ordered
    groups: dict[str, dict]                     # group name -> group config (incl. optional parent)
    group_members: dict[str, list[str]]         # group name -> direct member task names
    foreach_bases: dict[str, list[str]]         # base name -> expanded task names
    edges: list[tuple[str, str]]                # (upstream_ref, downstream_ref) - refs may be task, base or group names
    operator_aliases: dict[str, Any]
    ref_errors: list[str] = field(default_factory=list)

    # ------------------------------------------------------------------ #
    def resolve_ref(self, ref: str) -> list[str]:
        """Expand a reference (task / foreach base / group) to concrete task names."""
        if ref in self.tasks:
            return [ref]
        if ref in self.foreach_bases:
            return list(self.foreach_bases[ref])
        if ref in self.groups:
            names: list[str] = []
            for member in self.group_members.get(ref, []):
                names.append(member)
            for child, cfg in self.groups.items():
                if cfg.get("parent") == ref:
                    names.extend(self.resolve_ref(child))
            return names
        raise KeyError(ref)

    def ref_exists(self, ref: str) -> bool:
        return ref in self.tasks or ref in self.foreach_bases or ref in self.groups


# --------------------------------------------------------------------------- #


def normalize(spec: dict) -> Pipeline:
    errors: list[str] = []
    dag_cfg = dict(spec.get("dag") or {})
    templates = spec.get("task_templates") or {}
    task_defaults = spec.get("task_defaults") or {}
    groups = {str(k): dict(v or {}) for k, v in (spec.get("task_groups") or {}).items()}
    raw_tasks = spec.get("tasks")

    if isinstance(raw_tasks, list):  # also accept a list of {name: ..., ...}
        converted = {}
        for i, t in enumerate(raw_tasks):
            name = t.get("name") or t.get("task_id")
            if not name:
                errors.append(f"tasks[{i}] needs a 'name'")
                continue
            converted[str(name)] = {k: v for k, v in t.items() if k != "name"}
        raw_tasks = converted
    if not raw_tasks:
        errors.append("No tasks defined: add a `tasks { ... }` block")
        raise ConfigError(errors)

    for gname in groups:
        if not NAME_RE.match(gname):
            errors.append(f"Task group name '{gname}' may only contain letters, digits, '_' and '-'")

    tasks: dict[str, TaskNode] = {}
    foreach_bases: dict[str, list[str]] = {}
    disabled: set[str] = set()

    for base, raw in raw_tasks.items():
        base = str(base)
        if not NAME_RE.match(base):
            errors.append(f"Task name '{base}' may only contain letters, digits, '_' and '-'")
            continue
        raw = dict(raw or {})

        # 1. defaults -> template -> task
        cfg = deep_merge(task_defaults, {})
        tpl_name = raw.get("template")
        if tpl_name:
            if tpl_name not in templates:
                errors.append(f"Task '{base}': template '{tpl_name}' not found in task_templates")
            else:
                cfg = deep_merge(cfg, templates[tpl_name])
        cfg = deep_merge(cfg, raw)

        if cfg.get("enabled", True) is False:
            disabled.add(base)
            continue

        # 2. foreach expansion
        if "foreach" in cfg:
            loop = cfg.pop("foreach")
            if isinstance(loop, list):
                items, var = loop, "item"
            elif isinstance(loop, dict):
                items, var = loop.get("items"), loop.get("as", "item")
            else:
                errors.append(f"Task '{base}': foreach must be a list or {{ items = [...], as = name }}")
                continue
            if not isinstance(items, list) or not items:
                errors.append(f"Task '{base}': foreach needs a non-empty list of items")
                continue
            expanded = []
            for idx, item in enumerate(items):
                try:
                    item_cfg = substitute_item(copy.deepcopy(cfg), var, item)
                except KeyError as exc:
                    errors.append(f"Task '{base}': {exc.args[0]}")
                    break
                if item_cfg.get("enabled", True) is False:
                    continue
                if "task_id" in item_cfg:
                    name = str(item_cfg["task_id"])
                else:
                    key = item if not isinstance(item, dict) else item.get("id", item.get("name", idx))
                    name = f"{base}__{slug(key)}"
                expanded.append(name)
                _add_task(tasks, name, base, item_cfg, errors)
            foreach_bases[base] = expanded
        else:
            name = str(cfg.get("task_id", base))
            _add_task(tasks, name, base, cfg, errors)
            if name != base:  # allow referencing by config key too
                foreach_bases[base] = [name]

    # 3. groups: membership + parent checks
    group_members: dict[str, list[str]] = {g: [] for g in groups}
    for node in tasks.values():
        g = node.config.get("group")
        if g is None:
            continue
        if g not in groups:
            # Auto-create a group that is only referenced from tasks.
            groups[g] = {}
            group_members[g] = []
        group_members[g].append(node.name)
    for gname, gcfg in groups.items():
        parent = gcfg.get("parent")
        if parent and parent not in groups:
            errors.append(f"Task group '{gname}': parent group '{parent}' does not exist")
    _check_group_cycles(groups, errors)

    for name in set(groups) & (set(tasks) | set(foreach_bases)):
        errors.append(f"'{name}' is used both as a task name and a task group name; rename one")

    # 4. edges
    edges: list[tuple[str, str]] = []
    for node in tasks.values():
        refs = node.config.get("upstream", node.config.get("depends_on", [])) or []
        if isinstance(refs, str):
            refs = [refs]
        node.upstream_refs = [str(r) for r in refs if str(r) not in disabled]
        for ref in node.upstream_refs:
            edges.append((ref, node.name))

    for i, chain in enumerate(spec.get("dependencies") or []):
        try:
            edges.extend((u, d) for u, d in parse_chain(chain) if u not in disabled and d not in disabled)
        except ValueError as exc:
            errors.append(f"dependencies[{i}] {chain!r}: {exc}")

    pipeline = Pipeline(
        dag=dag_cfg,
        tasks=tasks,
        groups=groups,
        group_members=group_members,
        foreach_bases=foreach_bases,
        edges=edges,
        operator_aliases=spec.get("operator_aliases") or {},
    )

    if errors:
        raise ConfigError(sorted(set(errors), key=errors.index))

    # Unknown references are reported by the validator alongside its other checks.
    for up, down in edges:
        for ref in (up, down):
            if not pipeline.ref_exists(ref):
                pipeline.ref_errors.append(f"Dependency refers to unknown task or group '{ref}' (in {up} >> {down})")
    return pipeline


def _add_task(tasks: dict, name: str, base: str, cfg: dict, errors: list[str]) -> None:
    if not NAME_RE.match(name):
        errors.append(f"Task id '{name}' (from '{base}') may only contain letters, digits, '_' and '-'")
        return
    if name in tasks:
        errors.append(f"Duplicate task name '{name}'")
        return
    tasks[name] = TaskNode(name=name, base=base, config=cfg)


def _check_group_cycles(groups: dict, errors: list[str]) -> None:
    for start in groups:
        seen, current = set(), start
        while current:
            if current in seen:
                errors.append(f"Task group '{start}' has a circular parent chain")
                break
            seen.add(current)
            current = (groups.get(current) or {}).get("parent")


def parse_chain(chain: str) -> list[tuple[str, str]]:
    """'a >> [b, c] >> d'  ->  [(a,b), (a,c), (b,d), (c,d)].  Also accepts '<<'."""
    if not isinstance(chain, str):
        raise ValueError("each entry must be a string like 'a >> b >> [c, d]'")
    if "<<" in chain and ">>" in chain:
        raise ValueError("mix of '>>' and '<<' in one chain; use one direction")
    reverse = "<<" in chain
    parts = [p.strip() for p in chain.split("<<" if reverse else ">>")]
    if len(parts) < 2 or any(not p for p in parts):
        raise ValueError("needs at least two steps, e.g. 'extract >> load'")
    segments = [_segment(p) for p in parts]
    if reverse:
        segments.reverse()
    pairs = []
    for ups, downs in zip(segments, segments[1:]):
        pairs.extend((u, d) for u in ups for d in downs)
    return pairs


def _segment(text: str) -> list[str]:
    if text.startswith("["):
        if not text.endswith("]"):
            raise ValueError(f"unclosed list in '{text}'")
        names = [n.strip() for n in text[1:-1].split(",") if n.strip()]
    else:
        names = [text]
    if not names:
        raise ValueError("empty list []")
    for n in names:
        if not NAME_RE.match(n):
            raise ValueError(f"'{n}' is not a valid task or group name")
    return names
