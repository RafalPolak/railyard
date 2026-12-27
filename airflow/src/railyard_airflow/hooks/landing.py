"""The landing zone: raw files that never change, and the work lists that jobs exchange."""

from __future__ import annotations

import json
import re
from pathlib import PurePosixPath
from typing import IO, Any

from railyard_airflow.hooks import stores

BUCKET = "railyard-landing"


def key_of(uri: str) -> str:
    """The part of a URI that S3 calls the key. Anything outside the landing zone is a mistake."""
    prefix = f"s3://{BUCKET}/"
    if not uri.startswith(prefix):
        raise ValueError(f"{uri} is not in the landing zone")
    return uri.removeprefix(prefix)


def name_of(uri: str) -> str:
    """``<sha256>__<original name>``, the same in every folder."""
    return PurePosixPath(uri).name


def original_name(uri: str) -> str:
    """What the partner has called the file. The name itself may contain two underscores as well."""
    return name_of(uri).partition("__")[2]


class Landing:
    """The bucket for everything that comes from outside, before anybody has worked on it."""

    def __init__(self) -> None:
        self.s3 = stores.object_store()

    def store(self, file: IO[bytes], key: str) -> str:
        """The key contains the hash, so writing it again writes the same bytes."""
        self.s3.load_file_obj(file, key, BUCKET, replace=True)
        return f"s3://{BUCKET}/{key}"

    def copy(self, uri: str, folder: str) -> str:
        """Copies within the bucket, without the bytes coming through here."""
        target = f"{folder}/{name_of(uri)}"
        self.s3.copy_object(key_of(uri), target, BUCKET, BUCKET)
        return f"s3://{BUCKET}/{target}"

    def write_json(self, value: Any, key: str) -> str:
        """Stores a work list or a waybill, and returns its URI."""
        self.s3.load_string(json.dumps(value), key, BUCKET, replace=True)
        return f"s3://{BUCKET}/{key}"

    def read_json(self, uri: str) -> Any:
        """Reads what ``write_json`` or a job has written."""
        return json.loads(self.s3.read_key(key_of(uri), BUCKET))


def work_key(dag_id: str, run_id: str, name: str) -> str:
    """Where tasks of a run leave lists for each other: too long for XCom and command lines."""
    return f"work/{dag_id}/{re.sub(r'[^A-Za-z0-9_.-]', '_', run_id)}/{name}.json"
