"""Logic of ``ry04_receiving``: from a partner's server into the landing zone, exactly once."""

from __future__ import annotations

import hashlib
import tempfile
from collections.abc import Iterable, Mapping
from datetime import date
from functools import partial
from itertools import batched
from typing import IO, Any

from airflow.sdk.exceptions import AirflowSkipException

from railyard_airflow.hooks import remote
from railyard_airflow.hooks.landing import Landing
from railyard_airflow.hooks.registry import Registry
from railyard_airflow.logic.completeness import RemoteFile
from railyard_airflow.logic.sources import Source

#: One mapped task per file would spend more time starting than transferring.
BATCH_SIZE = 40
#: Larger files wait on disk instead of in memory while they travel.
SPOOL_BYTES = 16 * 1024 * 1024


def new_batches(source: Source, files: Iterable[Mapping[str, Any]]) -> list[list[dict[str, Any]]]:
    unseen = Registry().unseen(source.name, [RemoteFile(**file) for file in files])
    return [[file.as_dict() for file in batch] for batch in batched(unseen, BATCH_SIZE)]


def transfer(
    source: Source, batch: Iterable[Mapping[str, Any]], received: date
) -> list[dict[str, Any]]:
    """Copies a batch into the landing zone. Repeating it writes the same bytes to the same keys."""
    landing = Landing()
    deliveries = []
    with remote.connect(source) as server:
        for entry in batch:
            file = RemoteFile(**entry)
            digest = hashlib.sha256()
            with tempfile.SpooledTemporaryFile(max_size=SPOOL_BYTES) as spool:
                server.read(file.path, partial(_hash_and_write, digest, spool))
                size = spool.tell()
                spool.seek(0)
                sha256 = digest.hexdigest()
                key = f"inbox/source={source.name}/dt={received}/{sha256}__{file.name}"
                uri = landing.store(spool, key)
            delivery = {**file.as_dict(), "size": size, "sha256": sha256, "uri": uri}
            # The waybill travels with the goods: the landing zone explains itself.
            waybill = {**delivery, "source": source.name, "received": received.isoformat()}
            landing.write_json(waybill, f"manifests/{sha256}.json")
            # The listed size, so that the next listing recognises this version of the file.
            deliveries.append({**delivery, "size": file.size})
    return deliveries


def _hash_and_write(digest: Any, file: IO[bytes], chunk: bytes) -> None:
    digest.update(chunk)
    file.write(chunk)


def register(
    source: Source, deliveries: Iterable[Iterable[Mapping[str, Any]]], dag_run: Any
) -> int:
    """Books all deliveries of the run. Only new content is worth waking anybody up for."""
    flat = [delivery for batch in deliveries for delivery in batch]
    new = Registry().register(source.name, dag_run.dag_id, dag_run.run_id, flat)
    if new == 0:
        raise AirflowSkipException(f"{len(flat)} files, all of them known already")
    return new


def archive(source: Source, files: Iterable[Mapping[str, Any]], today: date) -> int:
    """Clears the partner's outbox. Safe to repeat: what is gone has been archived before."""
    # Inside the outbox, because on an SFTP server the login directory itself is read-only.
    folder = f"{source.remote_dir}/archive/{today:%Y/%m/%d}"
    suffix = getattr(source.completeness, "suffix", None)
    moved = 0
    with remote.connect(source) as server:
        present = {file.path for file in server.list(source.remote_dir)}
        for path in (file["path"] for file in files if file["path"] in present):
            # The marker first, or a crash in between would leave a marker without a file.
            if suffix and path + suffix in present:
                server.delete(path + suffix)
            server.move(path, folder)
            moved += 1
    return moved
