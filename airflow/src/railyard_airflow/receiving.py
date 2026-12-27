"""Logic of ``ry04_receiving``: from a partner's server into the landing zone, exactly once."""

from __future__ import annotations

import hashlib
import logging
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

log = logging.getLogger(__name__)

#: One mapped task per file would spend more time starting than transferring.
BATCH_SIZE = 40
#: Larger files wait on disk instead of in memory while they travel.
SPOOL_BYTES = 16 * 1024 * 1024


def new_batches(source: Source, files: Iterable[Mapping[str, Any]]) -> list[list[dict[str, Any]]]:
    """The files that we do not have yet, in portions for one mapped task each."""
    listed = [RemoteFile(**file) for file in files]
    unseen = Registry().unseen(source.name, listed)
    log.info("%s files on the server of %s, %s are new", len(listed), source.name, len(unseen))
    return [[file.as_dict() for file in batch] for batch in batched(unseen, BATCH_SIZE)]


def transfer(
    source: Source, batch: Iterable[Mapping[str, Any]], received: date
) -> list[dict[str, Any]]:
    """Copies a batch into the landing zone. Repeating it writes the same bytes to the same keys.

    A file that has another size than in the listing has been replaced in the meantime. Perhaps we
    have read half of the old one and half of the new one, so it is left for the next run.
    """
    landing = Landing()
    deliveries = []
    with remote.connect(source) as server:
        for entry in batch:
            file = RemoteFile(**entry)
            digest = hashlib.sha256()
            with tempfile.SpooledTemporaryFile(max_size=SPOOL_BYTES) as spool:
                server.read(file.path, partial(_hash_and_write, digest, spool))
                size = spool.tell()
                if size != file.size:
                    log.warning(
                        "%s had %s bytes when we looked and has %s now: the next run takes it",
                        file.path,
                        file.size,
                        size,
                    )
                    continue
                spool.seek(0)
                sha256 = digest.hexdigest()
                key = f"inbox/source={source.name}/dt={received}/{sha256}__{file.name}"
                uri = landing.store(spool, key)
            delivery = {**file.as_dict(), "sha256": sha256, "uri": uri}
            # The waybill travels with the goods: the landing zone explains itself.
            waybill = {**delivery, "source": source.name, "received": received.isoformat()}
            landing.write_json(waybill, f"manifests/{sha256}.json")
            deliveries.append(delivery)
            log.info("%s, %s bytes, is landed as %s", file.path, size, uri)
    return deliveries


def _hash_and_write(digest: Any, file: IO[bytes], chunk: bytes) -> None:
    """While the bytes pass by, so that the file is read only once."""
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
    """Clears the partner's outbox. Safe to repeat: what is gone has been archived before.

    :param files: as they were listed at the start of the run. One that looks different now is a new
        version that nobody has read yet, so it has to stay
    """
    # Inside the outbox, because on an SFTP server the login directory itself is read-only.
    folder = f"{source.remote_dir}/archive/{today:%Y/%m/%d}"
    suffix = getattr(source.completeness, "suffix", None)
    moved = 0
    with remote.connect(source) as server:
        present = {file.path: file for file in server.list(source.remote_dir)}
        for file in (RemoteFile(**file) for file in files):
            if file.path not in present:
                continue
            if present[file.path] != file:
                log.warning("%s has been replaced since we read it, so it stays", file.path)
                continue
            # The marker first, or a crash in between would leave a marker without a file.
            if suffix and file.path + suffix in present:
                server.delete(file.path + suffix)
            server.move(file.path, folder)
            moved += 1
    log.info("%s files moved to %s on the server of %s", moved, folder, source.name)
    return moved
