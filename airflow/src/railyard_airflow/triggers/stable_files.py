"""Waits for complete files on a remote server without holding a worker slot."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from typing import Any

from airflow.triggers.base import BaseTrigger, TriggerEvent

from railyard_airflow.hooks import remote
from railyard_airflow.logic import completeness
from railyard_airflow.logic.completeness import RemoteFile
from railyard_airflow.logic.sources import Source

log = logging.getLogger(__name__)


class StableRemoteFileTrigger(BaseTrigger):  # type: ignore[misc]
    """Fires with the list of complete files as soon as there is at least one.

    Whether we have received them before is not decided here: the triggerer watches servers, the
    registry is the business of tasks.
    """

    def __init__(self, source: dict[str, Any], poll_interval: float) -> None:
        super().__init__()
        self.source = source
        self.poll_interval = poll_interval

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """How the triggerer, another process, can create the same trigger."""
        path = f"{type(self).__module__}.{type(self).__qualname__}"
        return path, {"source": self.source, "poll_interval": self.poll_interval}

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Looks again and again, until a file is complete or the task's time is up."""
        source = Source.model_validate(self.source)
        rule = source.completeness
        # Two looks have to be this far apart to prove that nothing changes any more.
        pause = getattr(rule, "interval_s", self.poll_interval)
        earlier: list[RemoteFile] | None = None
        while True:
            # The FTP and SFTP libraries block, so they get a thread and the event loop stays free.
            listing = await asyncio.to_thread(self._list, source)
            ready = completeness.complete(rule, source.patterns, listing, earlier)
            log.info("%s: %s files, %s complete", source.name, len(listing), len(ready))
            if ready:
                orphans = completeness.orphan_markers(rule, listing)
                yield TriggerEvent(
                    {"files": [file.as_dict() for file in ready], "orphan_markers": orphans}
                )
                return
            earlier = listing
            await asyncio.sleep(pause)

    @staticmethod
    def _list(source: Source) -> list[RemoteFile]:
        """One connection per look. An open one would take a login away from the partner."""
        with remote.connect(source) as server:
            return server.list(source.remote_dir)
