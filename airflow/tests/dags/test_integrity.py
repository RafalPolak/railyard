import json
import time
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import integrity
import pendulum
import pytest
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, Asset, AssetAll

from railyard_airflow import assets, settings

DAGS_DIR = Path(__file__).parents[2] / "dags"
DAG_FILES = sorted(DAGS_DIR.glob("ry*.py"))
POOLS = DAGS_DIR.parents[1] / "infra/airflow/pools.json"
PARSE_BUDGET_S = 0.2


def test_all_dags_import(dagbag):
    assert dagbag.import_errors == {}
    assert len(dagbag.dags) >= len(DAG_FILES) > 0


def test_every_dag_follows_the_rules(dagbag):
    pools = {"default_pool", *json.loads(POOLS.read_text())}
    found = {dag_id: integrity.dag_violations(dag, pools) for dag_id, dag in dagbag.dags.items()}
    assert {dag_id: v for dag_id, v in found.items() if v} == {}


def test_dag_ids_match_their_file(dagbag):
    for dag_id, dag in dagbag.dags.items():
        assert dag_id.split("__")[0] in dag.fileloc, dag_id


@pytest.mark.parametrize("path", DAG_FILES, ids=lambda path: path.stem)
def test_source_rules(path):
    assert integrity.source_violations(path) == []


@pytest.mark.parametrize("path", DAG_FILES, ids=lambda path: path.stem)
def test_parse_time(path, dagbag):
    """The file's own work, best of three. Provider imports are warm, as `dagbag` ran first."""
    source = compile(path.read_text(encoding="utf-8"), path, "exec")
    timings = []
    for _ in range(3):
        started = time.perf_counter()
        exec(source, {"__name__": path.stem, "__file__": str(path)})  # noqa: S102
        timings.append(time.perf_counter() - started)
    assert min(timings) < PARSE_BUDGET_S


def test_a_service_that_restarts_costs_no_run(dagbag):
    """In e2e/chaos, 15 seconds without a database were enough to lose a run that tried twice."""
    pauses = [settings.DEFAULT_ARGS["retry_delay"] * 2**n for n in range(4)]
    assert settings.DEFAULT_ARGS["retry_exponential_backoff"] is True
    assert sum(pauses, timedelta()) >= timedelta(minutes=2)
    impatient = {
        f"{dag_id}.{task.task_id}": task.retries
        for dag_id, dag in dagbag.dags.items()
        for task in dag.tasks
        if task.retries < 3 and dag_id != "ry01_signal_check"
    }
    assert impatient == {}


def test_asset_graph(dagbag):
    assert integrity.asset_violations(dagbag.dags.values(), assets.ALL) == []


# --- The rules themselves ------------------------------------------------------------------


def test_dag_rules_catch_a_bad_dag():
    with DAG("bad", schedule=None, catchup=True) as bad:
        EmptyOperator(task_id="t", owner="airflow", retries=0, pool="puddle")
    assert set(integrity.dag_violations(bad)) == {
        "needs a tier:1..4 tag",
        "needs a domain:* tag",
        "needs doc_md",
        "needs a static start_date",
        "catchup is only for allow-listed interval DAGs",
        "t: needs a docstring or doc_md",
        "t: needs an owner",
        "t: pool puddle is not in pools.json",
        "t: needs retries >= 1",
        "t: needs an execution_timeout",
    }


def test_dag_rules_accept_a_good_dag():
    with DAG(
        "good",
        schedule=None,
        start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
        catchup=False,
        tags=["tier:1", "domain:test"],
        doc_md="docs",
    ) as good:
        EmptyOperator(
            task_id="t",
            doc_md="docs",
            owner="railyard",
            retries=1,
            execution_timeout=timedelta(minutes=1),
        )
    assert integrity.dag_violations(good) == []


@pytest.mark.parametrize(
    ("line", "expected"),
    [
        ("datetime.now()", "wall clock (datetime.now)"),
        ("datetime.datetime.now()", "wall clock (datetime.now)"),
        ("pendulum.now('UTC')", "wall clock (pendulum.now)"),
        ("time.time()", "wall clock (time.time)"),
        ("Variable.get('x')", "Variable.get belongs in the library"),
        ("BaseHook.get_connection('x')", "BaseHook.get_connection belongs in the library"),
    ],
)
def test_source_rules_catch(tmp_path, line, expected):
    path = tmp_path / "bad.py"
    path.write_text(f"max_active_runs = 1\nplain()\n{line}\n")
    assert integrity.source_violations(path) == [f"line 3: {expected}"]


def test_source_rules_require_max_active_runs(tmp_path):
    path = tmp_path / "bad.py"
    path.write_text("x = 1\n")
    assert integrity.source_violations(path) == ["must set max_active_runs explicitly"]


def asset_dag(dag_id, consumes=(), produces=()):
    condition = AssetAll(*map(Asset, consumes)) if consumes else None
    return SimpleNamespace(
        dag_id=dag_id,
        timetable=SimpleNamespace(asset_condition=condition),
        tasks=[SimpleNamespace(outlets=[Asset(name) for name in produces])],
    )


def test_asset_rules():
    chain = [asset_dag("a", produces=["x"]), asset_dag("b", ["x"], ["y"]), asset_dag("c", ["y"])]
    assert integrity.asset_violations(chain, "xy") == []
    assert integrity.asset_violations(chain, "x") == ["y: not in assets.py"]
    assert integrity.asset_violations([asset_dag("a", ["ghost"])], ["ghost"]) == [
        "ghost: consumed but never produced"
    ]
    cycle = [asset_dag("a", ["y"], ["x"]), asset_dag("b", ["x"], ["y"])]
    assert integrity.asset_violations(cycle, "xy") == ["asset cycle through: a, b"]
