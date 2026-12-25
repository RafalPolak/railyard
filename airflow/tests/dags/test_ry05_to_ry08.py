"""ry05 to ry08: whole DAGs with played containers and a real Postgres."""

import integrity
import pytest

from railyard_airflow import assets

DATES = ["2026-03-27", "2026-03-28"]


def test_every_file_rolls_onto_its_track(run_dag, landed, warehouse, s3, mails, statuses):
    landed("wagons 1", "w.xml")
    landed("trains 1", "t.cif")
    landed("holiday photo <b>", "photo.xml")
    state, tasks = run_dag("ry05_hump_router")
    assert state == "success"
    assert {task for task, found in tasks.items() if found == "skipped"} == {
        "promote_delay_reports"
    }
    assert statuses() == {
        "w.xml": "CLASSIFIED",
        "t.cif": "CLASSIFIED",
        "photo.xml": "QUARANTINED",
    }
    [(domain, uri)] = warehouse(
        "SELECT domain, landing_uri FROM ops.file_registry WHERE remote_path = 'w.xml'"
    )
    assert domain == "wagon_events"
    assert uri.startswith("s3://railyard-landing/wagon_events/dt=")
    assert s3.objects[uri.removeprefix("s3://railyard-landing/")] == b"wagons 1"
    assert sum(key.startswith("inbox/") for key in s3.objects) == 3  # the inbox never changes

    [(reason, quarantined)] = warehouse("SELECT reason, quarantine_uri FROM ops.quarantine_file")
    assert reason == "UNRECOGNISED"
    assert "/quarantine/reason=UNRECOGNISED/dt=" in quarantined
    mail = mails.call_args.kwargs
    assert mail["subject"] == "[railyard] 1 files refused: ftp_partner_a"
    assert "photo.xml" in mail["html_content"]
    assert "&lt;b&gt;" in mail["html_content"]


def test_without_pending_files_the_router_rests(run_dag, landed, containers):
    landed("wagons 1", status="PARSED", domain="wagon_events")
    state, tasks = run_dag("ry05_hump_router")
    assert (state, tasks["classify"], tasks["finalize"]) == ("success", "skipped", "skipped")
    assert containers.runs == []


@pytest.mark.parametrize(
    ("dag_id", "domain", "word", "silver"),
    [
        (
            "ry06_timetable_ingest",
            "timetables",
            "trains",
            ["timetable-silver", "schedule-effective"],
        ),
        ("ry07_wagon_events_ingest", "wagon_events", "wagons", ["wagon-events-silver"]),
        ("ry08_delay_reports", "delay_reports", "delays", ["delay-reports-silver"]),
    ],
)
def test_ingestion(
    run_dag, landed, warehouse, containers, mails, dag_id, domain, word, silver, statuses
):
    landed(f"{word} 1", "good", "CLASSIFIED", domain)
    landed(f"{word} 2 truncated", "bad", "CLASSIFIED", domain)
    landed("other", "other", "CLASSIFIED", "somebody_else")
    state, tasks = run_dag(dag_id)
    assert (state, set(tasks.values())) == ("success", {"success"})

    assert [name for name, _ in containers.runs] == ["validate", "bronze-load", *silver, "dq-audit"]
    checked = containers.runs[0][1]["out"]
    assert containers.runs[1][1] == {"work": checked, "domain": domain}
    audit = containers.runs[-1][1]
    assert (audit["work"], audit["affected_dates"]) == (checked, DATES)
    assert [dataset.split(".")[0] for dataset in audit["datasets"]] == ["bronze", "silver"]

    assert statuses() == {"good": "PARSED", "bad": "QUARANTINED", "other": "CLASSIFIED"}
    assert mails.call_count == 1
    assert warehouse("SELECT count(*) FROM ops.job_runs WHERE exit_code = 0") == [
        (3 + len(silver),)
    ]


def test_if_every_file_is_broken_no_spark_job_starts(
    run_dag, landed, warehouse, containers, statuses
):
    landed("wagons truncated", "bad", "CLASSIFIED", "wagon_events")
    state, tasks = run_dag("ry07_wagon_events_ingest")
    assert (state, tasks["parse_to_bronze"], tasks["mark_parsed"]) == (
        "success",
        "skipped",
        "skipped",
    )
    assert [name for name, _ in containers.runs] == ["validate"]
    assert statuses() == {"bad": "QUARANTINED"}


def test_failed_data_quality_leaves_the_files_for_the_next_run(
    run_dag, landed, warehouse, containers, statuses
):
    landed("wagons 1", "good", "CLASSIFIED", "wagon_events")
    containers.failing = "dq-audit"
    state, tasks = run_dag("ry07_wagon_events_ingest")
    assert (state, tasks["dq"], tasks["mark_parsed"]) == ("failed", "failed", "upstream_failed")
    assert statuses() == {"good": "CLASSIFIED"}
    assert warehouse("SELECT exit_code FROM ops.job_runs WHERE job = 'dq-audit'") == [(20,)]
    containers.failing = None
    assert run_dag("ry07_wagon_events_ingest")[0] == "success"
    assert statuses() == {"good": "PARSED"}


def test_the_asset_chain_from_the_inbox_to_silver(dagbag):
    def consumed(dag_id):
        return integrity.consumed_assets(dagbag.dags[dag_id].timetable.asset_condition)

    assert consumed("ry05_hump_router") == {assets.INBOX.name}
    assert consumed("ry06_timetable_ingest") == {"landing.timetables"}
    assert consumed("ry07_wagon_events_ingest") == {"landing.wagon_events"}
    assert consumed("ry08_delay_reports") == {"landing.delay_reports"}
    final = dagbag.dags["ry06_timetable_ingest"].get_task("timetables.mark_parsed")
    assert {asset.name for asset in final.outlets} == {
        "silver.schedule",
        "silver.schedule_effective",
    }


def test_dq_results_are_booked_with_their_job(warehouse):
    from railyard_airflow.hooks.registry import Registry

    check = {
        "dataset": "silver.t",
        "check": "unique",
        "severity": "WARN",
        "passed": False,
        "observed": "1 of 2 rows",
        "expected": "0 rows",
    }
    for _ in range(2):  # a repeated booking is no second booking
        Registry().save_job_run(
            "d/r/t/1", "dq-audit", 0, {"rows_in": 1, "dq": {"results": [check]}}
        )
    assert warehouse("SELECT job_run_id, check_name, passed FROM ops.dq_results") == [
        ("d/r/t/1", "unique", False)
    ]


def test_only_files_of_the_landing_zone_can_be_read(s3):
    from railyard_airflow.hooks.landing import Landing

    with pytest.raises(ValueError, match="not in the landing zone"):
        Landing().read_json("s3://railyard-truth/storm/faults.csv")
