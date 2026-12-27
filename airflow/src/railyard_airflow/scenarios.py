"""Logic of ``ry03_scenario_dispatcher``: orders for the simulator and what it answers."""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping
from datetime import date
from typing import Any

from airflow.sdk import Param, PokeReturnValue
from airflow.sdk.exceptions import AirflowException, AirflowFailException

log = logging.getLogger(__name__)

#: Must match the files in sim/scenarios; a test compares them.
SCENARIOS = ["normal_week", "dst_weekend", "storm", "partner_outage", "schema_drift"]
FAULT_PROFILES = ["none", "mild", "harsh"]
TARGETS = ["registry", "ftp_a", "ftp_b", "sftp", "kafka", "tms", "weather"]
FROM_SCENARIO = "as the scenario says"


def params() -> dict[str, Param]:
    """The trigger form. Airflow rejects values that do not fit before a run even exists."""
    return {
        "scenario": Param(
            "dst_weekend",
            type="string",
            enum=SCENARIOS,
            title="Scenario",
            description="What makes these days special. See sim/scenarios.",
        ),
        "start_date": Param("2026-03-27", type="string", format="date", title="First day"),
        "days": Param(3, type="integer", minimum=1, maximum=14, title="Days"),
        "seed": Param(
            42,
            type="integer",
            minimum=0,
            title="Seed",
            description="The same seed always gives exactly the same data.",
        ),
        "fault_profile": Param(
            FROM_SCENARIO,
            type="string",
            enum=[FROM_SCENARIO, *FAULT_PROFILES],
            title="Faults",
            description="How often partners send broken, late or duplicate data.",
        ),
        "volume": Param(
            1,
            type="integer",
            minimum=1,
            maximum=20,
            title="Volume",
            description="Times the usual number of wagons, for load tests.",
        ),
        "targets": Param(
            TARGETS,
            type="array",
            items={"type": "string", "enum": TARGETS},
            examples=TARGETS,
            minItems=1,
            uniqueItems=True,
            title="Publish to",
            description="Remove kafka if the stack runs without the streaming profile.",
        ),
    }


def build_order(values: Mapping[str, Any], run_id: str) -> dict[str, Any]:
    """The request body. Its id comes from the run, so a retried POST is not a second order."""
    try:
        start = date.fromisoformat(values["start_date"])
    except ValueError as error:
        # JSON Schema's "date" is only a hint: 2026-02-30 gets through the form.
        raise AirflowFailException(f"start_date: {error}") from None
    order = {
        "request_id": re.sub(r"[^A-Za-z0-9_.-]", "_", run_id),
        "scenario": values["scenario"],
        "start_date": start.isoformat(),
        "days": values["days"],
        "seed": values["seed"],
        "targets": values["targets"],
        "volume": values["volume"],
    }
    if values["fault_profile"] != FROM_SCENARIO:
        order["fault_profile"] = values["fault_profile"]
    log.info("order for the simulator: %s", order)
    return order


def accepted(response: Any) -> bool:
    """A refused order stays refused, so only trouble on the server's side is retried."""
    if response.status_code >= 500:
        raise AirflowException(f"simulator: HTTP {response.status_code} {response.text}")
    if response.status_code != 202:
        raise AirflowFailException(f"the simulator refused: {response.json()['error']}")
    return True


def finished(response: Any) -> PokeReturnValue:
    """Whether the simulator is done, and what it has published."""
    run = response.json()
    log.info("run %s is %s", run.get("run_id"), run["status"])
    if run["status"] == "FAILED":
        raise AirflowFailException(f"the simulation failed: {run['error']}")
    return PokeReturnValue(is_done=run["status"] == "SUCCEEDED", xcom_value=run.get("summary"))


def report(summary: Mapping[str, Any]) -> str:
    """The outcome in one readable line."""
    published = ", ".join(f"{count} to {name}" for name, count in summary["published"].items())
    faults = sum(summary["faults"].values())
    return (
        f"{summary['scenario']} from {summary['start_date']}, {summary['days']} days, "
        f"seed {summary['seed']}: published {published}; "
        f"{summary['truth']['trains']} trains, {summary['truth']['wagon_events']} wagon events, "
        f"{faults} injected faults"
    )
