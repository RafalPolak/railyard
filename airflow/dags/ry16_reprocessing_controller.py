"""ry16: work out the past again, on request. See docs/dags/ry16_reprocessing_controller.md."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task

from railyard_airflow import assets, jobs, mails, notifiers, reprocessing, settings
from railyard_airflow.operators.job import RailyardJobOperator
from railyard_airflow.task_groups.ingest import SPARK


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    # Two of them could want to change the same days.
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=3),
    default_args=settings.DEFAULT_ARGS,
    params=reprocessing.params(),
    tags=["tier:4", "domain:operations"],
    doc_md=settings.load_doc("ry16_reprocessing_controller"),
    on_failure_callback=notifiers.run_failed(
        "The past is as it was, unless the task `publish` has succeeded. Look at the record in "
        "ops.reprocessing_log."
    ),
)
def ry16_reprocessing_controller():
    """Work on branches, compare, then publish or drop. Or undo, or work out only the results."""

    @task(multiple_outputs=True)
    def validate_request(params=None, run_id=None) -> dict:
        """Checks the form, and opens a record in `ops.reprocessing_log`."""
        return reprocessing.open_request(params, run_id)

    @task.branch
    def choose_way(request: dict) -> str:
        """On branches, back to an earlier state, or only the results again?"""
        ways = {reprocessing.GOLD: "results_only", reprocessing.UNDO: "undo"}
        return ways.get(request["mode"], "open_branches")

    @task.branch
    def choose_start(request: dict) -> list[str]:
        """With or without parsing the files again?"""
        replay = ["replay_files"] if request["mode"] == reprocessing.REPLAY else []
        return ["plan_days", *replay]

    @task
    def plan_days(request: dict) -> list[dict]:
        """One order per day, so that days can be worked out side by side."""
        return [{"domain": request["domain"], "date": day} for day in request["days"]]

    @task.branch
    def decide(request: dict, comparison: dict) -> str:
        """Publishes only what is wanted, plausible and really different."""
        good = reprocessing.verdict(request, comparison) == "COMMITTED"
        return "publish" if good else "discard"

    # Everything that reads silver days works them out again by itself. Nobody is triggered by name.
    # It pulls what it needs to know instead of taking it as an argument: every argument is a task
    # before this one, and `validate_request` would always be the "one success", also in a dry run.
    @task(outlets=[assets.REPROCESSED], trigger_rule="none_failed_min_one_success")
    def announce(ti=None, outlet_events=None) -> list[str]:
        """Tells the DAGs behind it which days of the past have changed."""
        request = ti.xcom_pull(task_ids="validate_request")
        comparison = ti.xcom_pull(task_ids="compare") or {}
        days = comparison.get("affected_dates") or request["days"]
        outlet_events[assets.REPROCESSED].extra = {
            "domain": request["domain"],
            "affected_dates": days,
        }
        return days

    @task(trigger_rule="all_done")
    def close_record(request, comparison, published, discarded, undone, days, run_id=None) -> str:
        """Writes down how it ended, whatever happened, and tells whoever has asked."""
        from airflow.sdk.exceptions import AirflowFailException

        if request is None:
            raise AirflowFailException("the request was refused, see validate_request")
        closed = published or discarded or undone
        status = reprocessing.close_record(run_id, request, comparison, closed, days)
        mails.send(*reprocessing.mail(request, comparison, status, run_id))
        if status == "FAILED":
            raise AirflowFailException("a task before this one has failed")
        return status

    def job(task_id, name, **kwargs) -> RailyardJobOperator:
        """A Spark job with the usual settings, unless one of them is given."""
        params = kwargs.pop("params_for_job")
        return RailyardJobOperator(
            task_id=task_id, job=name, params_for_job=params, **(SPARK | kwargs)
        )

    request = validate_request()
    domain, days = request["domain"], request["days"]
    way = choose_way(request)

    # All jobs of a run share the branch that this one opens (ADR-0016).
    prepare = job("open_branches", "reprocess-prepare", params_for_job={"domain": domain})
    start = choose_start(request)
    replay = job(
        "replay_files", "reprocess-replay", params_for_job={"domain": domain, "dates": days}
    )
    orders = plan_days(request)
    rebuild = RailyardJobOperator.partial(
        task_id="rebuild_day",
        job="reprocess-day",
        doc_md=jobs.WHAT_IT_DOES["reprocess-day"],
        map_index_template="{{ task.params_for_job['date'] }}",
        trigger_rule="none_failed_min_one_success",
        **(SPARK | {"pool": "reprocessing"}),
    ).expand(params_for_job=orders)
    compare = job(
        "compare",
        "reprocess-compare",
        params_for_job={
            "domain": domain,
            "dates": days,
            "max_loss_percent": request["max_loss_percent"],
        },
    )
    snapshots = prepare.output["snapshots"]
    publish, discard = (
        job(
            task_id,
            "reprocess-finish",
            params_for_job={"domain": domain, "publish": yes, "snapshots": snapshots},
        )
        for task_id, yes in (("publish", True), ("discard", False))
    )
    undo = job(
        "undo",
        "reprocess-undo",
        params_for_job={"domain": domain, "snapshots": request["snapshots"]},
    )
    results_only = EmptyOperator(
        task_id="results_only", doc_md="Nothing to do here: only the results are worked out again."
    )
    announced = announce()

    way >> prepare >> start >> [replay, orders]
    [replay, orders] >> rebuild >> compare >> decide(request, compare.output) >> [publish, discard]
    way >> [undo, results_only]
    [results_only, publish, undo] >> announced
    close_record(request, compare.output, publish.output, discard.output, undo.output, announced)


ry16_reprocessing_controller()
