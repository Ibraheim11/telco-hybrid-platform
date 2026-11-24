import os
from dataclasses import asdict
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path

import numpy as np
import psycopg
import pytest
import sklearn

from app.config import FEATURES, DatabaseSettings
from ml.artifacts import publish
from workers.scoring_worker import (
    SCORING_LOCK,
    Activity,
    merge_features,
    read_features,
    score_customers,
)

ROOT = Path(__file__).resolve().parents[1]
PROFILE = {
    "region": "Cairo",
    "plan_type": "Basic",
    "contract_type": "Monthly",
    "age": 35,
    "tenure_months": 12,
    "monthly_fee": Decimal("200.00"),
    "autopay": 1,
}


class FrozenPredictor:
    """Serialized inference fixture with no training or preprocessing state."""

    feature_names_in_ = FEATURES
    classes_ = [0, 1]

    def __init__(self, probabilities):
        self.probabilities = probabilities

    def predict_proba(self, frame):
        assert tuple(frame.columns) == FEATURES
        return np.array([[1 - p, p] for p in self.probabilities[: len(frame)]])


def activate(path, version, probabilities, *, sklearn_version=sklearn.__version__):
    publish(
        path,
        {
            "pipeline": FrozenPredictor(probabilities),
            "metadata": {
                "format_version": 1,
                "features": list(FEATURES),
                "model_version": version,
                "prediction_threshold": 0.5,
                "versions": {"scikit-learn": sklearn_version},
            },
        },
        {},
        {},
    )


def test_merge_uses_only_surviving_observed_dates_and_keeps_contract():
    gold = {
        **PROFILE,
        "avg_daily_minutes": 10.0,
        "avg_daily_data_gb": 2.0,
        "support_calls_30d": 12,
        "late_payments_30d": 2,
        "days_since_last_activity": 1,
    }
    merged = merge_features(
        gold,
        Activity(120.0, 24.0, 12, 2),
        Activity(110.0, 22.0, 11, 1),
        Activity(25.0, 5.0, 1, 1),
        (12, 11, 2),
        date(2026, 11, 19),
        date(2026, 11, 23),
        date(2026, 11, 20),
        date(2026, 11, 24),
    )
    assert tuple(merged) == FEATURES
    assert merged == {
        **PROFILE,
        "avg_daily_minutes": 135 / 13,
        "avg_daily_data_gb": 27 / 13,
        "support_calls_30d": 12,
        "late_payments_30d": 2,
        "days_since_last_activity": 1,
    }
    assert isinstance(merged["monthly_fee"], Decimal)
    assert type(merged["support_calls_30d"]) is int
    assert type(merged["avg_daily_minutes"]) is float


def test_no_history_recency_sentinel_and_real_thirty_are_distinguished():
    gold = {
        **PROFILE,
        **dict.fromkeys(FEATURES[7:], 0),
        "days_since_last_activity": 30,
    }
    snapshot = date(2026, 11, 20)
    empty = Activity()
    for last, expected in [(None, 30), (snapshot - timedelta(days=30), 34)]:
        merged = merge_features(
            gold,
            empty,
            empty,
            empty,
            (12, 12, 0),
            last,
            None,
            snapshot,
            snapshot + timedelta(days=4),
        )
        assert merged["days_since_last_activity"] == expected


@pytest.mark.parametrize("ids", [[], [True], [0], [2**63], [1] * 101])
def test_invalid_ids_fail_before_database(ids):
    with pytest.raises(ValueError, match="positive bigint"):
        score_customers(ids)


def test_unavailable_postgres(tmp_path):
    settings = DatabaseSettings(str(tmp_path), 5432, "unavailable", "nobody", "unused")
    with pytest.raises(psycopg.OperationalError):
        score_customers([1], settings=settings)


@pytest.fixture
def disposable_postgres():
    if os.environ.get("TELCO_TEST_SCORING_POSTGRES") != "1":
        pytest.skip("Enable only with a fresh disposable PostgreSQL database")
    settings = DatabaseSettings.from_env()
    with psycopg.connect(
        **asdict(settings), autocommit=True, connect_timeout=5
    ) as connection:
        existing = connection.execute(
            """
            SELECT nspname FROM pg_namespace
            WHERE nspname IN ('raw', 'analytics', 'serving')
        """
        ).fetchall()
        if existing:
            pytest.fail("Use an empty disposable database with no Telco schemas")
        connection.execute((ROOT / "infra/init.sql").read_text())
        yield connection, settings


def seed(connection):
    now = connection.execute("SELECT statement_timestamp()").fetchone()[0]
    day = now.astimezone(UTC).date()
    snapshot = day - timedelta(days=3)
    connection.execute(
        """
        INSERT INTO raw.customers
        SELECT id, 35, 'Cairo', 'Basic', 'Monthly', 12, 200, 1, 0
        FROM generate_series(1, 2) AS id
    """
    )
    dates = [snapshot - timedelta(days=29)] + [
        snapshot - timedelta(days=offset) for offset in range(11)
    ]
    with connection.cursor() as cursor:
        cursor.executemany(
            "INSERT INTO raw.daily_activity VALUES (1, %s, 10, 2, 1, 0, 1)",
            [(d,) for d in dates],
        )
    model_sql = (
        ROOT / "dbt/telco/models/marts/customer_churn_features.sql"
    ).read_text()
    model_sql = model_sql.replace(
        "{{ ref('stg_daily_activity') }}", "raw.daily_activity"
    )
    model_sql = model_sql.replace("{{ ref('stg_customers') }}", "raw.customers")
    connection.execute("CREATE TABLE analytics.customer_churn_features AS " + model_sql)
    events = [
        ("overlap", "usage", 700, 700, snapshot, 0, 0),
        ("support", "support", 5, 1, day - timedelta(days=2), 1, 0),
        ("late", "late_payment", 0, 0, day - timedelta(days=2), 0, 1),
        ("usage", "usage", 21, 3, day - timedelta(days=1), 0, 0),
        ("future", "usage", 800, 800, day + timedelta(days=1), 0, 0),
    ]
    with connection.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO raw.live_events VALUES (%s, 1, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            [
                (
                    eid,
                    kind,
                    minutes,
                    gb,
                    datetime.combine(d, time.min, UTC),
                    calls,
                    late,
                )
                for eid, kind, minutes, gb, d, calls, late in events + [events[1]]
            ],
        )
    return now, snapshot


def stored(connection):
    return connection.execute(
        "SELECT * FROM serving.predictions ORDER BY customer_id"
    ).fetchall()


@pytest.mark.postgres
def test_postgres_worker_atomic_reload_and_source_preservation(
    disposable_postgres, tmp_path
):
    connection, settings = disposable_postgres
    now, snapshot = seed(connection)

    def score(*ids):
        return score_customers(ids, settings=settings, artifact_dir=tmp_path)

    def sources():
        return [
            connection.execute(query).fetchall()
            for query in (
                "SELECT * FROM raw.customers ORDER BY customer_id",
                "SELECT * FROM raw.daily_activity ORDER BY customer_id, activity_date",
                "SELECT * FROM raw.live_events ORDER BY event_id",
                "SELECT * FROM analytics.customer_churn_features ORDER BY customer_id",
            )
        ]

    original_sources = sources()
    assert len(original_sources[2]) == 5
    records, observed_snapshot = read_features(connection, [1, 2], now)
    assert observed_snapshot == snapshot
    assert records == [
        {
            **PROFILE,
            "avg_daily_minutes": 136 / 13,
            "avg_daily_data_gb": 26 / 13,
            "support_calls_30d": 12,
            "late_payments_30d": 1,
            "days_since_last_activity": 1,
        },
        {
            **PROFILE,
            **dict.fromkeys(FEATURES[7:], 0),
            "days_since_last_activity": 30,
        },
    ]
    with pytest.raises(ValueError, match="Missing, incomplete"):
        score(1)
    assert stored(connection) == []

    activate(tmp_path, "fixture-v1", [0.30, 0.70])
    result = score(2, 1, 1)
    assert result["customers_scored"] == 2
    first = stored(connection)
    assert [row[:4] for row in first] == [
        (1, 0.30, "Medium", "fixture-v1"),
        (2, 0.70, "High", "fixture-v1"),
    ]
    assert all(row[4] == datetime.fromisoformat(result["updated_at"]) for row in first)
    score(1, 2)
    repeat = stored(connection)
    assert [row[:4] for row in repeat] == [row[:4] for row in first]
    assert repeat[0][4] > first[0][4]

    # A second session holding the worker lock must prevent any scoring writes.
    connection.execute("SELECT pg_advisory_lock(%s::bigint)", (SCORING_LOCK,))
    try:
        with pytest.raises(ValueError, match="Another scoring worker"):
            score(1)
    finally:
        connection.execute("SELECT pg_advisory_unlock(%s::bigint)", (SCORING_LOCK,))

    activate(tmp_path, "bad", [0.2], sklearn_version="incompatible")
    with pytest.raises(ValueError, match="version mismatch"):
        score(1)
    activate(tmp_path, "fixture-v2", [0.29, 0.69])
    with pytest.raises(ValueError, match="Missing or duplicate Gold"):
        score(1, 3)
    with pytest.raises(ValueError, match="outside the current UTC scoring window"):
        read_features(connection, [1], now + timedelta(days=30))
    with connection.transaction(force_rollback=True):
        connection.execute(
            """
            UPDATE analytics.customer_churn_features
            SET support_calls_30d = support_calls_30d + 1 WHERE customer_id = 1
        """
        )
        with pytest.raises(ValueError, match="Gold activity disagrees"):
            read_features(connection, [1], now)
    with connection.transaction(force_rollback=True):
        connection.execute(
            """
            UPDATE analytics.customer_churn_features
            SET snapshot_date = snapshot_date - 1 WHERE customer_id = 2
        """
        )
        with pytest.raises(ValueError, match="one non-null snapshot"):
            read_features(connection, [1], now)
    assert stored(connection) == repeat

    # Fail the second write in a real database transaction after the first succeeds.
    connection.execute(
        """
        ALTER TABLE serving.predictions ADD CHECK (
            customer_id <> 2 OR model_version <> 'fixture-v2'
        )
    """
    )
    with pytest.raises(psycopg.errors.CheckViolation):
        score(1, 2)
    assert stored(connection) == repeat
    score(1)
    assert [row[:4] for row in stored(connection)] == [
        (1, 0.29, "Low", "fixture-v2"),
        (2, 0.70, "High", "fixture-v1"),
    ]
    assert sources() == original_sources
