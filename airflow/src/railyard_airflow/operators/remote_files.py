"""The task that waits for files. It spends its life in the triggerer."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from airflow.sdk.bases.sensor import BaseSensorOperator

from railyard_airflow.logic.sources import Source
from railyard_airflow.triggers.stable_files import StableRemoteFileTrigger


class RemoteFilesSensor(BaseSensorOperator):  # type: ignore[misc]
    """Returns the complete files of a source. With ``soft_fail``, an empty server skips the run."""

    def __init__(self, *, source: Source, **kwargs: Any) -> None:
        super().__init__(soft_fail=True, **kwargs)
        self.source = source

    def execute(self, context: Any) -> None:
        """Hands over to the triggerer at once, and frees the worker."""
        self.defer(
            trigger=StableRemoteFileTrigger(
                self.source.model_dump(mode="json"), self.poke_interval
            ),
            method_name="execute_complete",
            timeout=timedelta(seconds=self.timeout),
        )

    def execute_complete(self, context: Any, event: dict[str, Any]) -> list[dict[str, Any]]:
        """Back from the triggerer, with the files."""
        for marker in event["orphan_markers"]:
            self.log.warning("%s: the marker %s has no file", self.source.name, marker)
        self.log.info("%s: %s complete files", self.source.name, len(event["files"]))
        return list(event["files"])
