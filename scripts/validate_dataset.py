"""Stream source CSVs; keep uniqueness/FK indexes on temporary SQLite storage."""

import argparse
import csv
import hashlib
import json
import re
import sqlite3
import tempfile
from contextlib import closing
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path

from app.config import ROOT

PROFILE_COLUMNS = (
    "customer_id",
    "age",
    "region",
    "plan_type",
    "contract_type",
    "tenure_months",
    "monthly_fee",
    "autopay",
    "churned",
)
EVENT_COLUMNS = (
    "event_id",
    "customer_id",
    "activity_date",
    "usage_minutes",
    "data_gb",
    "support_call",
    "late_payment",
)
DAILY_COLUMNS = (
    "customer_id",
    "activity_date",
    "usage_minutes",
    "data_gb",
    "support_call",
    "late_payment",
    "event_count",
)
CATEGORIES = {
    "region": {"Cairo", "Alex", "Delta", "UpperEgypt"},
    "plan_type": {"Basic", "Plus", "Premium"},
    "contract_type": {"Monthly", "Annual"},
}


def file_hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def integer(value: str, maximum: int, minimum: int = 0) -> int:
    if not re.fullmatch(r"[0-9]+", value):
        raise ValueError("expected a nonnegative integer")
    result = int(value)
    if not minimum <= result <= maximum:
        raise ValueError(f"integer outside [{minimum}, {maximum}]")
    return result


def number(value: str) -> Decimal:
    try:
        result = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("expected a number") from exc
    if not result.is_finite() or result < 0 or result > Decimal("1e300"):
        raise ValueError("expected a finite nonnegative number <= 1e300")
    if result and float(result) == 0:
        raise ValueError("number underflows the Spark/PostgreSQL double contract")
    return result


def window_contract(dates: list[str]) -> dict:
    if not dates:
        raise ValueError("No observed activity dates")
    observed = sorted(set(date.fromisoformat(d) for d in dates))
    snapshot = observed[-1]
    start = snapshot - timedelta(days=29)
    covered = [d.isoformat() for d in observed if start <= d <= snapshot]
    return {
        "snapshot_date": snapshot.isoformat(),
        "lookback_start": start.isoformat(),
        "lookback_calendar_days": 30,
        "observed_dates_in_window": covered,
        "daily_average_denominator": len(covered),
        "unobserved_window_days": 30 - len(covered),
        "daily_average_rule": "sum in inclusive 30-day window / observed date count",
    }


def validate_dataset(source: Path, expect_supplied: bool = False) -> dict:
    source = source.resolve()
    report = {
        "valid": False,
        "error_count": 0,
        "errors": [],
        "files": {},
        "profile_rows": 0,
        "activity_rows": 0,
        "unique_events": 0,
        "identical_duplicate_events": 0,
        "conflicting_duplicate_events": 0,
    }

    def error(path, row, message):
        report["error_count"] += 1
        if len(report["errors"]) < 30:
            report["errors"].append(f"{Path(path).name}:{row}: {message}")

    profiles = source / "customer_profiles.csv"
    activities = sorted(source.glob("activity_*.csv"))
    expected = {profiles.name, *(p.name for p in activities)}
    unexpected = {p.name for p in source.glob("*.csv")} - expected
    if unexpected:
        error(source, 0, f"Unexpected CSV files: {sorted(unexpected)}")
    if not activities:
        error(source, 0, "No dated activity CSV files")
    dates = set()
    totals = {key: Decimal(0) for key in EVENT_COLUMNS[3:]}
    with tempfile.TemporaryDirectory(prefix="telco-validation-") as temporary:
        with closing(sqlite3.connect(str(Path(temporary) / "keys.sqlite"))) as db:
            db.executescript(
                "PRAGMA cache_size=-2048; PRAGMA temp_store=FILE;"
                "CREATE TABLE customers(id INTEGER PRIMARY KEY);"
                "CREATE TABLE events(id TEXT PRIMARY KEY, payload TEXT NOT NULL);"
            )
            for path in [profiles, *activities]:
                is_profile = path == profiles
                columns = PROFILE_COLUMNS if is_profile else EVENT_COLUMNS
                if not path.is_file() or path.is_symlink():
                    error(
                        path, 0, "Missing regular source file or symbolic link refused"
                    )
                    continue
                before = file_hash(path)
                count = 0
                filename_date = None
                if not is_profile:
                    try:
                        filename_date = date.fromisoformat(
                            path.stem.removeprefix("activity_")
                        )
                        if path.name != f"activity_{filename_date.isoformat()}.csv":
                            raise ValueError("noncanonical date")
                    except ValueError:
                        error(path, 0, "Expected activity_YYYY-MM-DD.csv filename")
                try:
                    with path.open(encoding="utf-8-sig", newline="") as stream:
                        reader = csv.reader(stream, strict=True)
                        header = next(reader, [])
                        if tuple(header) != columns:
                            error(
                                path,
                                1,
                                f"Expected exact header {columns}; got {header}",
                            )
                            continue
                        for line, values in enumerate(reader, start=2):
                            count += 1
                            if len(values) != len(columns):
                                error(
                                    path,
                                    line,
                                    f"Expected {len(columns)} fields; "
                                    f"got {len(values)}",
                                )
                                continue
                            record = dict(zip(columns, values))
                            try:
                                if any(not v or v != v.strip() for v in values):
                                    raise ValueError(
                                        "Blank or surrounding-whitespace field"
                                    )
                                cid = integer(record["customer_id"], 2**63 - 1, 1)
                                if is_profile:
                                    integer(record["age"], 32767)
                                    integer(record["tenure_months"], 2**31 - 1)
                                    fee = number(record["monthly_fee"])
                                    if fee > Decimal(
                                        "9999999999.99"
                                    ) or fee != fee.quantize(Decimal("0.01")):
                                        raise ValueError(
                                            "monthly_fee does not fit NUMERIC(12,2)"
                                        )
                                    for key, allowed in CATEGORIES.items():
                                        if record[key] not in allowed:
                                            raise ValueError(
                                                f"Invalid {key}: {record[key]!r}"
                                            )
                                    for key in ("autopay", "churned"):
                                        if record[key] not in {"0", "1"}:
                                            raise ValueError(f"Invalid binary {key}")
                                    try:
                                        db.execute(
                                            "INSERT INTO customers VALUES (?)", (cid,)
                                        )
                                    except sqlite3.IntegrityError:
                                        raise ValueError(
                                            f"Duplicate customer_id {cid}"
                                        ) from None
                                else:
                                    day = date.fromisoformat(record["activity_date"])
                                    if (
                                        record["activity_date"] != day.isoformat()
                                        or day != filename_date
                                    ):
                                        raise ValueError(
                                            "activity_date disagrees "
                                            "with dated filename"
                                        )
                                    if not db.execute(
                                        "SELECT 1 FROM customers WHERE id=?", (cid,)
                                    ).fetchone():
                                        raise ValueError(f"Unknown customer_id {cid}")
                                    measures = [
                                        number(record[k]) for k in EVENT_COLUMNS[3:5]
                                    ]
                                    flags = [
                                        integer(record[k], 1) for k in EVENT_COLUMNS[5:]
                                    ]
                                    payload = json.dumps(
                                        [
                                            cid,
                                            day.isoformat(),
                                            *(str(v.normalize()) for v in measures),
                                            *flags,
                                        ]
                                    )
                                    previous = db.execute(
                                        "SELECT payload FROM events WHERE id=?",
                                        (record["event_id"],),
                                    ).fetchone()
                                    if previous:
                                        if previous[0] != payload:
                                            report["conflicting_duplicate_events"] += 1
                                            raise ValueError(
                                                "Conflicting duplicate event_id "
                                                f"{record['event_id']}"
                                            )
                                        report["identical_duplicate_events"] += 1
                                    else:
                                        db.execute(
                                            "INSERT INTO events VALUES (?,?)",
                                            (record["event_id"], payload),
                                        )
                                        for key, value in zip(
                                            EVENT_COLUMNS[3:], [*measures, *flags]
                                        ):
                                            totals[key] += value
                                    dates.add(day.isoformat())
                            except (ValueError, InvalidOperation) as exc:
                                error(path, line, str(exc))
                except (OSError, UnicodeError, csv.Error) as exc:
                    error(path, 0, f"Cannot parse CSV: {exc}")
                if not count:
                    error(path, 0, "Empty data file")
                after = file_hash(path)
                if before != after:
                    error(path, 0, "Source changed during validation")
                report["files"][path.name] = {
                    "rows": count,
                    "sha256": after,
                    "size_bytes": path.stat().st_size,
                }
                report["profile_rows" if is_profile else "activity_rows"] += count
            report["unique_events"] = db.execute(
                "SELECT count(*) FROM events"
            ).fetchone()[0]
    report["activity_files"] = len(activities)
    report["observed_dates"] = sorted(dates)
    report["unique_event_totals"] = {k: str(v) for k, v in totals.items()}
    if dates:
        report.update(window_contract(sorted(dates)))
    if expect_supplied:
        checks = {
            "profile_rows": 120000,
            "activity_files": 12,
            "activity_rows": 1020000,
            "unique_events": 1020000,
            "identical_duplicate_events": 0,
        }
        for key, expected_count in checks.items():
            if report[key] != expected_count:
                error(
                    source,
                    0,
                    f"Supplied dataset {key}: expected {expected_count}; "
                    f"got {report[key]}",
                )
        if any(
            v["rows"] != 85000
            for k, v in report["files"].items()
            if k.startswith("activity_")
        ):
            error(source, 0, "Supplied daily CSV count must be 85000 each")
    report["valid"] = report["error_count"] == 0
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=ROOT / "data/source")
    parser.add_argument("--expect-supplied", action="store_true")
    args = parser.parse_args()
    report = validate_dataset(args.source, args.expect_supplied)
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report["valid"] else 1)


if __name__ == "__main__":
    main()
