"""What ry15 expects of the data, and what it makes of what it sees. No I/O here."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path
from statistics import median
from typing import Annotated

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

OK, WARN, CRITICAL, UNKNOWN = "OK", "WARN", "CRITICAL", "UNKNOWN"
#: Turns the median distance into something comparable to a standard deviation.
MAD_SCALE = 1.4826
#: Below this many earlier values nobody can say what is normal.
ENOUGH_HISTORY = 4

Identifier = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)?$")]


class _Rule(BaseModel):
    """Unknown keys are mistakes, and nobody changes an expectation at runtime."""

    model_config = ConfigDict(extra="forbid", frozen=True)


class Freshness(_Rule):
    """Either new data every so often, or once a day before a certain time (UTC)."""

    #: One of the two: a table, or a partner who sends files
    asset: str | None = None
    source: str | None = None
    max_age: timedelta | None = None
    daily_by: time | None = None
    #: Whether somebody has to be told at once.
    critical: bool = False

    @model_validator(mode="after")
    def one_of_both(self) -> Freshness:
        """YAML cannot say "one of these two", so it is said here."""
        if (self.asset is None) == (self.source is None):
            raise ValueError("give either asset or source")
        if (self.max_age is None) == (self.daily_by is None):
            raise ValueError(f"{self.subject}: give either max_age or daily_by")
        return self

    @property
    def subject(self) -> str:
        """How findings and mails call it."""
        return self.asset or f"files from {self.source}"


class Volume(_Rule):
    """A number per day that should look like that of the same weekday in the weeks before."""

    subject: str
    table: Identifier
    date: Identifier
    columns: Annotated[tuple[Identifier, ...], Field(min_length=1)]


class Quarantine(_Rule):
    """Shares of what partners have sent within the last days."""

    days: int
    at_least: int
    warn: float
    critical: float


class Slos(_Rule):
    """The whole file."""

    freshness: tuple[Freshness, ...]
    volumes: tuple[Volume, ...]
    quarantine: Quarantine
    stuck_after: timedelta
    #: How long a warning or an alarm stays quiet after somebody was told.
    repeat_page: timedelta
    repeat_digest: timedelta


def load(path: Path) -> Slos:
    """A mistake in the file is an import error of the DAG and names the wrong field."""
    return Slos.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))


@dataclass(frozen=True)
class Finding:
    """The answer to one question about the data."""

    kind: str
    subject: str
    status: str
    observed: str
    expected: str

    def as_dict(self) -> dict[str, str]:
        """For XCom and the scorecard."""
        return asdict(self)


def _length(span: timedelta) -> str:
    """As people say it: ``35 min``, ``3 h 05 min``, ``4 days``."""
    hours, minutes = divmod(int(span.total_seconds()) // 60, 60)
    if hours >= 48:
        return f"{hours // 24} days"
    return f"{hours} h {minutes:02} min" if hours else f"{minutes} min"


def freshness(rule: Freshness, latest: datetime | None, now: datetime) -> Finding:
    """What never came at all is not late: nobody has connected this source yet."""

    def finding(status: str, observed: str, expected: str) -> Finding:
        if status == CRITICAL and not rule.critical:
            status = WARN
        return Finding("freshness", rule.subject, status, observed, expected)

    if rule.max_age is not None:
        expected = f"at most {_length(rule.max_age)} old"
    else:
        expected = f"every day by {rule.daily_by:%H:%M} UTC"
    if latest is None:
        return finding(UNKNOWN, "never updated", expected)
    age = now - latest
    observed = f"{_length(age)} old"
    if rule.max_age is not None:
        late, very_late = age > rule.max_age, age > 2 * rule.max_age
        return finding(CRITICAL if very_late else WARN if late else OK, observed, expected)
    assert rule.daily_by is not None  # noqa: S101 - the model guarantees it
    due = datetime.combine(now.date(), rule.daily_by, tzinfo=now.tzinfo)
    if now < due:
        due -= timedelta(days=1)
    # On time means: something new since the deadline of the day before
    return finding(OK if latest > due - timedelta(days=1) else CRITICAL, observed, expected)


def volume(subject: str, values: Mapping[date, float], today: date) -> Finding:
    """Compares the last complete day with the same weekday before, by median and median distance.

    Mean and standard deviation would let one odd day hide the next one.
    """
    days = sorted(day for day in values if day < today)
    if not days:
        return Finding("volume", subject, UNKNOWN, "no complete day yet", "a normal day")
    last = days[-1]
    before = [values[day] for day in days[:-1] if day.weekday() == last.weekday()][-8:]
    observed = f"{values[last]:g} on {last:%A, %d %B}"
    if len(before) < ENOUGH_HISTORY:
        return Finding(
            "volume", subject, UNKNOWN, observed, f"unknown, only {len(before)} such days before"
        )
    normal = median(before)
    # Without a floor, weeks that were all alike would make a single wagon more an anomaly
    spread = max(median(abs(value - normal) for value in before) * MAD_SCALE, 0.05 * normal, 1.0)
    low, high = max(normal - 3.5 * spread, 0.0), normal + 3.5 * spread
    status = OK if low <= values[last] <= high else WARN
    return Finding("volume", subject, status, observed, f"{low:.0f} to {high:.0f}")


def share(rule: Quarantine, subject: str, refused: int, total: int) -> Finding | None:
    """Nothing if there is too little to judge."""
    if total < rule.at_least:
        return None
    part = refused / total
    status = CRITICAL if part > rule.critical else WARN if part > rule.warn else OK
    return Finding(
        "quarantine",
        subject,
        status,
        f"{part:.1%} ({refused} of {total})",
        f"at most {rule.warn:.0%}",
    )


@dataclass(frozen=True)
class Alerts:
    """What has to be told now. ``page`` is for alarms, ``digest`` for everything that can wait."""

    page: list[dict[str, str]]
    digest: list[dict[str, str]]


def alerts(
    findings: Iterable[Mapping[str, str]],
    told: Mapping[tuple[str, str], tuple[str, datetime]],
    slos: Slos,
    now: datetime,
) -> Alerts:
    """What somebody has to hear about now. Everybody ignores an alarm that rings every hour.

    :param told: what was reported before: kind and subject to status and time
    """

    def is_news(finding: Mapping[str, str], quiet: timedelta) -> bool:
        status, at = told.get((finding["kind"], finding["subject"]), (None, now))
        got_worse = finding["status"] == CRITICAL and status == WARN
        return status is None or got_worse or now - at >= quiet

    def news(status: str, quiet: timedelta) -> list[dict[str, str]]:
        return [dict(f) for f in findings if f["status"] == status and is_news(f, quiet)]

    findings = list(findings)
    return Alerts(news(CRITICAL, slos.repeat_page), news(WARN, slos.repeat_digest))


def unanswered(results: Mapping[str, Sequence[Mapping[str, str]] | None]) -> list[dict[str, str]]:
    """All findings. A question without an answer is an alarm too, or nobody would notice."""
    found: list[dict[str, str]] = []
    for kind, findings in results.items():
        if findings is None:
            blind = Finding(kind, f"the {kind} check", CRITICAL, "could not be done", "an answer")
            found.append(blind.as_dict())
        else:
            found += [dict(finding) for finding in findings]
    return found
