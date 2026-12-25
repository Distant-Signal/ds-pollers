#!/usr/bin/env python3
"""Write entries.json: what poller-tfl must put on its stream.

  python3 crates/poller-tfl/tests/fixtures/expected_entries.py

Worked out from the two feeds beside this file and the times below, without
chrono, jiff or the poller, for `a_cycle_writes_the_pinned_entry`
(src/pinned_entries_tests.rs). Run it after changing a feed or a time. A
difference in what the poller writes is no reason to: find out why first.

It knows as much of TfL's answer as the feeds use. Stdlib only.
"""

import json
import re
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, NamedTuple

HERE = Path(__file__).resolve().parent
# When the cycle that read earlier-line-status.json began.
EARLIER = "2026-03-01T00:00:00Z"
FETCHED_AT = (
    "2026-11-18T10:00:00Z",
    "2026-11-18T10:00:00.120Z",
    "2026-11-18T10:00:00.123450Z",
    "2026-11-18T10:00:00.999999999Z",
    # Midnight in London, then in UTC.
    "2026-06-30T22:59:59.999Z",
    "2026-06-30T23:00:00Z",
    "2026-07-01T00:00:00Z",
    # The clocks go forward.
    "2026-03-29T00:59:59.999999999Z",
    "2026-03-29T01:00:00Z",
    # The clocks go back.
    "2026-10-25T00:30:00Z",
    "2026-10-25T00:59:59.999999999Z",
    "2026-10-25T01:00:00Z",
    "2026-10-25T01:30:00Z",
    "2028-02-29T23:59:59.999Z",
    "2026-12-31T23:59:59.999999Z",
    "2027-01-01T00:00:00Z",
    "2026-03-29T01:30:00.500Z",
)

STRICT = re.compile(
    r"(\d{4})-(\d\d)-(\d\d)[Tt](\d\d):(\d\d):(\d\d)(?:\.(\d+))?"
    r"(?:[Zz]|([+-])(\d\d):(\d\d))"
)
# Read as UTC. The leading zeros may be missing here only.
NO_OFFSET = re.compile(r"(\d{4})-(\d\d?)-(\d\d?)T(\d\d?):(\d\d?):(\d\d?)(?:\.(\d+))?")
# Where DS's number for a TfL severity is not TfL's.
SEVERITY = {20: 22}

type Json = dict[str, Any]  # parsed JSON


class Time(NamedTuple):
    """A moment in UTC: `datetime` alone holds no nanoseconds."""

    second: datetime
    nanos: int

    def text(self) -> str:
        """Return it as chrono's serde does: 0, 3, 6 or 9 decimals."""
        digits = f"{self.nanos:09}"
        while digits.endswith("000"):
            digits = digits[:-3]
        return f"{self.second.isoformat()}{'.' if digits else ''}{digits}Z"

    def millis(self) -> str:
        """Return it cut to milliseconds, as the stream's own fields are."""
        return f"{self.second.isoformat()}.{self.nanos // 1_000_000:03}Z"


# A time in the year 9999 is this one, and no end for a period.
NEVER = Time(datetime(9999, 1, 1), 0)  # noqa: DTZ001  # UTC, as all of them


def read(text: str) -> Time | None:
    """Return the time in the text, or None if the poller must not read it."""
    found = STRICT.fullmatch(text) or NO_OFFSET.fullmatch(text)
    if not found:
        return None
    year, month, day, hour, minute, second = map(int, found.groups()[:6])
    if year == NEVER.second.year:
        return NEVER
    nanos = int(f"{found[7] or '':0<9}"[:9])
    at = datetime(year, month, day, hour, minute, second)  # noqa: DTZ001  # UTC, and written without its offset
    if found.re is STRICT and found[8]:
        offset = timedelta(hours=int(found[9]), minutes=int(found[10]))
        at += offset if found[8] == "-" else -offset
    return Time(at, nanos)


def known(text: str) -> Time:
    """Return a time that must be readable."""
    if (time := read(text)) is None:
        raise ValueError(text)
    return time


def read_end(text: str | None) -> Time | None:
    """Return when a period ends, None if it does not."""
    end = known(text) if text else None
    return None if end == NEVER else end


class Period(NamedTuple):
    """One of a status's validity periods."""

    start: Time
    end: Time | None
    is_now: bool

    def covers(self, now: Time) -> bool:
        """Whether `now` is in it, both ends included."""
        return self.start <= now and (self.end is None or now <= self.end)


def validity(sent: list[Json], now: Time, fallback: Time) -> Json:
    """Return the one period that is kept.

    TfL's own current one, else the first that covers `now`, else the first to
    start.
    """
    periods = [
        Period(
            known(period["fromDate"]),
            read_end(period["toDate"]),
            period["isNow"],
        )
        for period in sent
    ]
    candidates = [
        *(period for period in periods if period.is_now),
        *(period for period in periods if period.covers(now)),
        *sorted(periods, key=lambda period: period.start),
        Period(fallback, None, is_now=True),
    ]
    chosen = candidates[0]
    return {
        "from_date": chosen.start.text(),
        "to_date": chosen.end.text() if chosen.end else None,
        "is_now": chosen.is_now or chosen.covers(now),
    }


def status(sent: Json, now: Time, fallback: Time, line: str) -> Json:
    """Return one status as the report has it."""
    severity = sent["statusSeverity"]
    report = {
        "severity": SEVERITY.get(severity, severity),
        "reason": sent.get("reason", "").strip() or sent["statusSeverityDescription"],
        "validity": validity(sent["validityPeriods"], now, fallback),
    }
    if disruption := sent.get("disruption"):
        report["disruption"] = {
            "category": disruption["category"],
            "description": disruption["description"],
            "affected_stops": [],
            "affected_routes": [],
            "source": f"tfl-line-status-{line}",
        }
    return report | {
        "data_quality": "tfl",
        "sample_availability": {"state": "no-coverage"},
        "full_coverage_availability": {"state": "not-enabled"},
    }


def is_malformed(line: Json) -> bool:
    """Whether a period of the line has a date that cannot be read."""
    return any(
        period[name] and not read(period[name])
        for sent in line["lineStatuses"]
        for period in sent["validityPeriods"]
        for name in ("fromDate", "toDate")
    )


def reports(feed: list[Json], now: Time, last: dict[str, Json]) -> list[Json]:
    """Return each line's report.

    A malformed line's is its last one, after all the others.
    """
    found = []
    for line in feed:
        if is_malformed(line):
            continue
        name = f"tfl-{line['id']}"
        fallback = read(line["modified"]) or now
        found.append(
            {
                "id": name,
                "name": line["name"],
                "mode_name": line["modeName"],
                "operators": ["TfL"],
                "statuses": [
                    status(sent, now, fallback, name) for sent in line["lineStatuses"]
                ],
            }
        )
    return found + [last[f"tfl-{line['id']}"] for line in feed if is_malformed(line)]


def entry(fetched_at: str, feed: list[Json], last: dict[str, Json]) -> Json:
    """Return the stream entry of the cycle that began at `fetched_at`."""
    now = known(fetched_at)
    body = reports(feed, now, last)
    return {
        "fetched_at": fetched_at,
        "fields": [
            ["v", "1"],
            ["schema", "tfl-line-status/1"],
            ["producer", "poller-tfl/POD"],
            ["key", f"tfl-line-status:{now.millis()}:1/1"],
            ["produced_at", now.millis()],
            ["enc", "json"],
            ["batch", now.millis()],
            ["part", "1"],
            ["parts", "1"],
            ["body", json.dumps(body, separators=(",", ":"), ensure_ascii=False)],
        ],
    }


def main() -> None:
    """Write entries.json."""
    earlier, feed = (
        json.loads((HERE / name).read_text(encoding="utf-8"))
        for name in ("earlier-line-status.json", "line-status.json")
    )
    last = {report["id"]: report for report in reports(earlier, known(EARLIER), {})}
    entries = [entry(fetched_at, feed, last) for fetched_at in FETCHED_AT]
    text = json.dumps(entries, indent=2, ensure_ascii=False)
    (HERE / "entries.json").write_text(f"{text}\n", encoding="utf-8")


if __name__ == "__main__":
    main()
