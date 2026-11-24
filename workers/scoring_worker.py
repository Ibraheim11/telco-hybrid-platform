"""Score a bounded set of customers once and atomically publish their predictions."""

import argparse
import json
import math
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, time, timedelta
from pathlib import Path

import pandas as pd
import psycopg
from psycopg import sql

from app.config import FEATURES, ROOT, DatabaseSettings
from ml.data import validate_features
from ml.model_service import ModelService

MAX_CUSTOMERS = 100
MAX_CUSTOMER_ID = 2**63 - 1
SCORING_LOCK = 70217005
LOOKBACK = timedelta(days=29)
STATIC_FEATURES = FEATURES[:7]

SNAPSHOT = """
    SELECT min(snapshot_date), max(snapshot_date), count(*) = count(snapshot_date),
           (SELECT max(activity_date) FROM raw.daily_activity)
    FROM analytics.customer_churn_features
"""
HISTORICAL = """
    SELECT customer_id, max(activity_date),
           sum(usage_minutes) FILTER (WHERE activity_date >= %(gold_start)s),
           sum(data_gb) FILTER (WHERE activity_date >= %(gold_start)s),
           sum(support_call) FILTER (WHERE activity_date >= %(gold_start)s),
           sum(late_payment) FILTER (WHERE activity_date >= %(gold_start)s),
           sum(usage_minutes) FILTER (WHERE activity_date >= %(start)s),
           sum(data_gb) FILTER (WHERE activity_date >= %(start)s),
           sum(support_call) FILTER (WHERE activity_date >= %(start)s),
           sum(late_payment) FILTER (WHERE activity_date >= %(start)s)
    FROM raw.daily_activity
    WHERE customer_id = ANY(%(ids)s) AND activity_date <= %(snapshot)s
    GROUP BY customer_id
"""
LIVE = """
    SELECT customer_id, max((created_at AT TIME ZONE 'UTC')::date),
           sum(usage_minutes), sum(data_gb), sum(support_call), sum(late_payment)
    FROM raw.live_events
    WHERE customer_id = ANY(%(ids)s)
      AND created_at >= %(live_start)s AND created_at <= %(as_of)s
    GROUP BY customer_id
"""
COVERAGE = """
    SELECT count(DISTINCT activity_date),
           count(DISTINCT activity_date) FILTER (WHERE activity_date >= %(start)s),
           (SELECT count(DISTINCT (created_at AT TIME ZONE 'UTC')::date)
            FROM raw.live_events
            WHERE created_at >= %(live_start)s AND created_at <= %(as_of)s)
    FROM raw.daily_activity
    WHERE activity_date BETWEEN %(gold_start)s AND %(snapshot)s
"""
UPSERT = """
    INSERT INTO serving.predictions
        (customer_id, churn_probability, risk_level, model_version, updated_at)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (customer_id) DO UPDATE SET
        churn_probability = EXCLUDED.churn_probability,
        risk_level = EXCLUDED.risk_level,
        model_version = EXCLUDED.model_version,
        updated_at = EXCLUDED.updated_at
    WHERE serving.predictions.updated_at < EXCLUDED.updated_at
"""


@dataclass(frozen=True)
class Activity:
    minutes: float = 0.0
    data_gb: float = 0.0
    support: int = 0
    late: int = 0

    @classmethod
    def from_sums(cls, values):
        return cls(*(0 if value is None else value for value in values))


def merge_features(
    gold,
    history,
    retained,
    live,
    coverage,
    last_history,
    last_live,
    snapshot,
    score_day,
):
    gold_days, retained_days, live_days = coverage
    recency = (snapshot - last_history).days if last_history is not None else 30
    if not (
        math.isclose(
            gold["avg_daily_minutes"],
            history.minutes / gold_days,
            rel_tol=1e-12,
            abs_tol=1e-9,
        )
        and math.isclose(
            gold["avg_daily_data_gb"],
            history.data_gb / gold_days,
            rel_tol=1e-12,
            abs_tol=1e-9,
        )
        and gold["support_calls_30d"] == history.support
        and gold["late_payments_30d"] == history.late
        and gold["days_since_last_activity"] == recency
    ):
        raise ValueError("Gold activity disagrees with historical customer-day data")

    # Preserve Gold's averages when its entire observed window survives.
    if gold_days == retained_days:
        retained = Activity(
            gold["avg_daily_minutes"] * gold_days,
            gold["avg_daily_data_gb"] * gold_days,
            gold["support_calls_30d"],
            gold["late_payments_30d"],
        )
    days = retained_days + live_days
    latest = last_live or last_history
    return {
        **{key: gold[key] for key in STATIC_FEATURES},
        "avg_daily_minutes": (retained.minutes + live.minutes) / days,
        "avg_daily_data_gb": (retained.data_gb + live.data_gb) / days,
        "support_calls_30d": retained.support + live.support,
        "late_payments_30d": retained.late + live.late,
        "days_since_last_activity": (score_day - latest).days if latest else 30,
    }


def read_features(connection, ids, as_of):
    score_day = as_of.astimezone(UTC).date()
    start = score_day - LOOKBACK
    first, snapshot, complete, raw_snapshot = connection.execute(SNAPSHOT).fetchone()
    if (
        not complete
        or first != snapshot
        or snapshot != raw_snapshot
        or snapshot is None
    ):
        raise ValueError("Gold must have one non-null snapshot matching raw history")
    if not start <= snapshot <= score_day:
        raise ValueError("Gold snapshot falls outside the current UTC scoring window")

    params = {
        "ids": ids,
        "snapshot": snapshot,
        "gold_start": snapshot - LOOKBACK,
        "start": start,
        "live_start": datetime.combine(snapshot + timedelta(days=1), time.min, UTC),
        "as_of": as_of,
    }
    profile_match = sql.SQL(" AND ").join(
        sql.SQL("g.{0} IS NOT DISTINCT FROM c.{0}").format(sql.Identifier(feature))
        for feature in STATIC_FEATURES
    )
    gold_query = sql.SQL(
        """
        SELECT g.customer_id, {}, c.customer_id IS NOT NULL AND ({})
        FROM analytics.customer_churn_features g
        LEFT JOIN raw.customers c USING (customer_id)
        WHERE g.customer_id = ANY(%s)
        LIMIT %s
    """
    ).format(
        sql.SQL(", ").join(sql.Identifier("g", name) for name in FEATURES),
        profile_match,
    )
    gold_rows = connection.execute(gold_query, (ids, len(ids) + 1)).fetchall()
    if len(gold_rows) != len(ids) or {row[0] for row in gold_rows} != set(ids):
        raise ValueError("Missing or duplicate Gold rows for requested customers")
    if any(not row[-1] for row in gold_rows):
        raise ValueError("Gold customer profile is missing or disagrees with raw")
    validate_features(pd.DataFrame([row[1:-1] for row in gold_rows], columns=FEATURES))

    coverage = connection.execute(COVERAGE, params).fetchone()
    history = {
        cid: (last, sums) for cid, last, *sums in connection.execute(HISTORICAL, params)
    }
    live = {cid: (last, sums) for cid, last, *sums in connection.execute(LIVE, params)}
    records = {}
    for cid, *values, _ in gold_rows:
        last_history, historical = history.get(cid, (None, [None] * 8))
        last_live, recent = live.get(cid, (None, [None] * 4))
        gold = dict(zip(FEATURES, values, strict=True))
        records[cid] = merge_features(
            gold,
            Activity.from_sums(historical[:4]),
            Activity.from_sums(historical[4:]),
            Activity.from_sums(recent),
            coverage,
            last_history,
            last_live,
            snapshot,
            score_day,
        )
    return [records[cid] for cid in ids], snapshot


def score_customers(customer_ids, *, settings=None, artifact_dir=ROOT / "artifacts"):
    """Write one all-or-nothing batch; each invocation loads the active model."""
    ids = list(customer_ids)
    if not 1 <= len(ids) <= MAX_CUSTOMERS or any(
        type(cid) is not int or not 1 <= cid <= MAX_CUSTOMER_ID for cid in ids
    ):
        raise ValueError(f"Supply 1–{MAX_CUSTOMERS} positive bigint customer IDs")
    ids = sorted(set(ids))
    settings = settings or DatabaseSettings.from_env()
    with psycopg.connect(
        **asdict(settings), connect_timeout=5, autocommit=True
    ) as connection:
        if not connection.execute(
            "SELECT pg_try_advisory_lock(%s::bigint)", (SCORING_LOCK,)
        ).fetchone()[0]:
            raise ValueError("Another scoring worker is running; retry after it exits")
        # Session lock precedes model resolution and the repeatable-read snapshot.
        with connection.transaction():
            connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            connection.execute("SET LOCAL synchronous_commit = on")
            connection.execute("SET LOCAL lock_timeout = '2s'")
            connection.execute("SET LOCAL statement_timeout = '10s'")
            connection.execute("SET LOCAL idle_in_transaction_session_timeout = '30s'")
            as_of = connection.execute("SELECT statement_timestamp()").fetchone()[0]
            model = ModelService(artifact_dir)
            version = model.metadata["model_version"]
            if not isinstance(version, str) or not version.strip() or "\x00" in version:
                raise ValueError("Invalid model version in active artifact")
            records, snapshot = read_features(connection, ids, as_of)
            predictions = model.predict_batch(records)
            with connection.cursor() as cursor:
                cursor.executemany(
                    UPSERT,
                    [
                        (
                            cid,
                            prediction["churn_probability"],
                            prediction["risk_level"],
                            version,
                            as_of,
                        )
                        for cid, prediction in zip(ids, predictions, strict=True)
                    ],
                )
                if cursor.rowcount != len(ids):
                    raise ValueError(
                        "A prediction already has an equal or newer timestamp"
                    )
    return {
        "customers_scored": len(ids),
        "model_version": version,
        "snapshot_date": snapshot.isoformat(),
        "updated_at": as_of.astimezone(UTC).isoformat(),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--customer-id", type=int, action="append", required=True)
    parser.add_argument("--artifact-dir", type=Path, default=ROOT / "artifacts")
    args = parser.parse_args()
    try:
        result = score_customers(args.customer_id, artifact_dir=args.artifact_dir)
    except (psycopg.Error, TypeError, ValueError) as exc:
        parser.exit(1, f"Scoring failed: {exc}\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
