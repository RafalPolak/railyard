"""When is a file on a remote server complete? FTP cannot tell, so each producer makes a promise."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import asdict, dataclass
from fnmatch import fnmatch
from pathlib import PurePosixPath
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field


@dataclass(frozen=True)
class RemoteFile:
    """A file as the server lists it. Size and time tell a new version from one we have."""

    path: str
    size: int
    modified: str

    @property
    def name(self) -> str:
        """Without its directory."""
        return PurePosixPath(self.path).name

    def as_dict(self) -> dict[str, Any]:
        """For XCom and trigger events."""
        return asdict(self)


class _Strategy(BaseModel):
    """One way in which a producer shows that a file is complete."""

    model_config = ConfigDict(extra="forbid", frozen=True)


class Marker(_Strategy):
    """``X`` is complete when ``X.done`` is there too."""

    strategy: Literal["marker"]
    suffix: str


class TempRename(_Strategy):
    """A file has another name until it is complete, for example ``X.part``."""

    strategy: Literal["temp_rename"]
    suffix: str


class SizeStable(_Strategy):
    """No promise at all. If nothing has changed for a while, it is probably complete."""

    strategy: Literal["size_stable"]
    interval_s: Annotated[int, Field(gt=0)]


Completeness = Annotated[Marker | TempRename | SizeStable, Field(discriminator="strategy")]


def complete(
    rule: Marker | TempRename | SizeStable,
    patterns: Iterable[str],
    listing: Iterable[RemoteFile],
    earlier: Iterable[RemoteFile] | None,
) -> list[RemoteFile]:
    """The files that are safe to download.

    ``earlier`` is the listing before this one, or None at the first look.
    """
    listing = list(listing)
    wanted = [file for file in listing if any(fnmatch(file.name, p) for p in patterns)]
    if isinstance(rule, Marker):
        names = {file.name for file in listing}
        return [file for file in wanted if file.name + rule.suffix in names]
    if isinstance(rule, TempRename):
        return [file for file in wanted if not file.name.endswith(rule.suffix)]
    unchanged = set(earlier or ())
    return [file for file in wanted if file in unchanged]


def orphan_markers(rule: Any, listing: Iterable[RemoteFile]) -> list[str]:
    """Markers whose file is missing. Not ours to solve, but somebody should hear about it."""
    if not isinstance(rule, Marker):
        return []
    names = {file.name for file in listing}
    markers = (name for name in names if name.endswith(rule.suffix))
    return sorted(marker for marker in markers if marker.removesuffix(rule.suffix) not in names)
