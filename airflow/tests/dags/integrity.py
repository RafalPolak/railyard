"""The DAG rules of docs/PLAN.md §8.5 as functions that return violations.

They are functions, not inline asserts, so test_integrity.py can prove that each rule catches
a bad DAG. A rule that never fires looks exactly like a clean code base.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

#: None so far. Past hours of an interval DAG are loaded with a backfill, when somebody asks for it.
CATCHUP_ALLOWED: set[str] = set()
WALL_CLOCK = {"now", "today", "utcnow", "time"}
WALL_CLOCK_OWNERS = {"datetime", "date", "pendulum", "time"}
METADATA_LOOKUPS = {("Variable", "get"), ("Connection", "get"), ("BaseHook", "get_connection")}


def dag_violations(dag, pools=("default_pool",)) -> list[str]:
    found = []
    tags = set(dag.tags)
    if not any(re.fullmatch(r"tier:[1-4]", tag) for tag in tags):
        found.append("needs a tier:1..4 tag")
    if not any(tag.startswith("domain:") for tag in tags):
        found.append("needs a domain:* tag")
    if not (dag.doc_md or "").strip():
        found.append("needs doc_md")
    if dag.start_date is None:
        found.append("needs a static start_date")
    if dag.catchup and dag.dag_id not in CATCHUP_ALLOWED:
        found.append("catchup is only for allow-listed interval DAGs")
    for task in dag.tasks:
        # The docstring of the function, or doc_md. Airflow shows it next to the task.
        if not (task.doc_md or "").strip():
            found.append(f"{task.task_id}: needs a docstring or doc_md")
        if task.owner in ("", "airflow"):
            found.append(f"{task.task_id}: needs an owner")
        if task.retries < 1:
            found.append(f"{task.task_id}: needs retries >= 1")
        if task.pool not in pools:
            found.append(f"{task.task_id}: pool {task.pool} is not in pools.json")
        if task.execution_timeout is None:
            found.append(f"{task.task_id}: needs an execution_timeout")
    return found


def source_violations(path: Path) -> list[str]:
    """Rules on the source text: things that must not run while the DAG file is parsed."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found = []
    if "max_active_runs" not in path.read_text(encoding="utf-8"):
        found.append("must set max_active_runs explicitly")
    for call in (node for node in ast.walk(tree) if isinstance(node, ast.Call)):
        if not isinstance(call.func, ast.Attribute):
            continue
        owner = call.func.value
        name = owner.id if isinstance(owner, ast.Name) else getattr(owner, "attr", "")
        if name in WALL_CLOCK_OWNERS and call.func.attr in WALL_CLOCK:
            found.append(f"line {call.lineno}: wall clock ({name}.{call.func.attr})")
        if (name, call.func.attr) in METADATA_LOOKUPS:
            found.append(f"line {call.lineno}: {name}.{call.func.attr} belongs in the library")
    return found


def consumed_assets(condition) -> set[str]:
    """The names in an asset expression such as ``a & (b | c)``."""
    if condition is None:
        return set()
    if hasattr(condition, "objects"):
        return set().union(*map(consumed_assets, condition.objects))
    # A timetable of our own has no assets, and Airflow says so with an object without a name
    return {condition.name} if hasattr(condition, "name") else set()


def asset_violations(dags, registered) -> list[str]:
    """Assets come from assets.py, have a producer, and never form a cycle between DAGs."""
    producers: dict[str, set[str]] = {}
    consumers: dict[str, set[str]] = {}
    for dag in dags:
        for task in dag.tasks:
            for outlet in task.outlets:
                producers.setdefault(outlet.name, set()).add(dag.dag_id)
        for name in consumed_assets(getattr(dag.timetable, "asset_condition", None)):
            consumers.setdefault(name, set()).add(dag.dag_id)
    found = [f"{name}: consumed but never produced" for name in consumers.keys() - producers.keys()]
    used = producers.keys() | consumers.keys()
    found += [f"{name}: not in assets.py" for name in sorted(used - set(registered))]

    downstream: dict[str, set[str]] = {}
    for name, sources in producers.items():
        for source in sources:
            downstream.setdefault(source, set()).update(consumers.get(name, set()))
    # Repeatedly drop DAGs with nothing downstream. Whatever is left is on, or leads to, a cycle.
    while leaves := {
        dag_id for dag_id, targets in downstream.items() if not targets & downstream.keys()
    }:
        downstream = {k: v for k, v in downstream.items() if k not in leaves}
    if downstream:
        found.append(f"asset cycle through: {', '.join(sorted(downstream))}")
    return found
