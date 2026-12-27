"""Every job that a DAG can start in a container, and what it does in one sentence.

The sentence is what Airflow shows for a task that runs the job. A job that is missing here is an
import error of its DAG, and a test compares the list with the jobs that exist in Java and Scala.
"""

from __future__ import annotations

WHAT_IT_DOES: dict[str, str] = {
    # ingest-cli, a plain JVM
    "classify": "Looks at the first bytes of each file and says what it is.",
    "validate": "Reads each file to its end: is it complete, and does it keep its contract?",
    # spark-jobs: from files, messages and databases to bronze and silver
    "bronze-load": "Parses files into typed rows. What cannot be read goes to a table of rejects.",
    "timetable-silver": "Works out the timetable as it stands after the newest file.",
    "schedule-effective": "Works out which train runs on which day, and when, in UTC.",
    "wagon-events-silver": "Turns the reports of all partners into one list of wagon events.",
    "delay-reports-silver": "Adds new statements about delays and marks the ones they replace.",
    "weather-silver": "Loads the answers of the weather service, and checks them.",
    "fleet-extract": "Reads what has changed in the fleet database since the watermark.",
    "fleet-scd2": "Works out the history of every wagon that has changed.",
    "fleet-reconcile": "Compares all wagon numbers: which have disappeared, which are back?",
    "consignments-silver": "Loads new consignment notes: which wagon has to go where.",
    "train-running-stream": "Reads new messages from Kafka. Bad ones go to the dead letters.",
    "train-running-silver": "Compares when trains passed with when they should have.",
    # spark-jobs: gold, as drafts that nobody sees before they are audited
    "yard-dwell-gold": "Works out how long wagons waited, and how full the tracks were.",
    "otp-gold": "Works out which trains were on time.",
    "delay-attribution-gold": "Traces every delay back to what started it.",
    "wagon-eta-gold": "Forecasts when each loaded wagon will arrive, and which ones are at risk.",
    "dq-audit": "Runs the data quality checks. If a blocking one fails, nothing is published.",
    "publish": "Shows the audited drafts to everybody.",
    "mart-export": "Copies published tables to the warehouse, for the dashboards.",
    # spark-jobs: changing the past, cleaning up, reports for partners
    "reprocess-prepare": "Opens a branch on every table of the domain. Readers see no change.",
    "reprocess-replay": "Parses the landed files of these days again, on the branch.",
    "reprocess-day": "Works out one day again, on the branch.",
    "reprocess-compare": "Compares the branch with what is published: what would change?",
    "reprocess-finish": "Publishes the branches, or drops them.",
    "reprocess-undo": "Goes back to the state before an earlier reprocessing.",
    "maintain-table": "Deletes old rows, joins small files and lets old states of a table expire.",
    "outbound-extract": "Writes what one partner gets to read about its own wagons.",
}
