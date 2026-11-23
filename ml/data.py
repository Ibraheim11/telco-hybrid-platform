"""Read-only Gold loading and strict training/inference data contracts."""

from dataclasses import asdict
from datetime import date
from decimal import Decimal
from numbers import Real

import numpy as np
import pandas as pd

from app.config import CATEGORICAL, FEATURES, NUMERIC, DatabaseSettings
from scripts.validate_dataset import CATEGORIES

METADATA = ("customer_id", "snapshot_date", "churned")
GOLD_COLUMNS = ("customer_id", "snapshot_date", *FEATURES, "churned")
SQL_TYPES = {
    "customer_id": "bigint",
    "snapshot_date": "date",
    "churned": "smallint",
    **{key: "text" for key in CATEGORICAL},
    "age": "smallint",
    "tenure_months": "integer",
    "monthly_fee": "numeric",
    "autopay": "smallint",
    "avg_daily_minutes": "double precision",
    "avg_daily_data_gb": "double precision",
    "support_calls_30d": "bigint",
    "late_payments_30d": "bigint",
    "days_since_last_activity": "integer",
}
INTEGER_FEATURES = {
    "age",
    "tenure_months",
    "autopay",
    "support_calls_30d",
    "late_payments_30d",
    "days_since_last_activity",
}


def validate_features(frame):
    if not isinstance(frame, pd.DataFrame):
        raise ValueError("Expected a feature DataFrame")
    if frame.columns.duplicated().any() or set(frame.columns) != set(FEATURES):
        raise ValueError(f"Expected exactly these 12 features: {FEATURES}")
    if frame.empty:
        raise ValueError("No feature rows supplied")
    result = frame.loc[:, list(FEATURES)].copy()
    for key in CATEGORICAL:
        if (
            not result[key]
            .map(lambda v: isinstance(v, str) and v in CATEGORIES[key])
            .all()
        ):
            raise ValueError(f"Invalid or missing categorical feature: {key}")
    for key in NUMERIC:
        if (
            not result[key]
            .map(
                lambda v: isinstance(v, (Real, Decimal))
                and not isinstance(v, (bool, np.bool_))
            )
            .all()
        ):
            raise ValueError(f"Expected numeric values, not strings/nulls/bools: {key}")
        values = result[key].to_numpy(dtype=float)
        if not np.isfinite(values).all() or (values < 0).any():
            raise ValueError(f"Expected finite nonnegative values: {key}")
        if key in INTEGER_FEATURES and not np.equal(values, np.floor(values)).all():
            raise ValueError(f"Expected integral values: {key}")
        if key == "autopay" and not np.isin(values, [0, 1]).all():
            raise ValueError("autopay must be 0 or 1")
        result[key] = values
    return result


def validate_gold(frame):
    if frame.columns.duplicated().any() or set(frame.columns) != set(GOLD_COLUMNS):
        raise ValueError(
            "Gold must contain exactly 12 features, ID, snapshot and target"
        )
    features = validate_features(frame.loc[:, list(FEATURES)])
    ids = frame["customer_id"]
    if not ids.map(
        lambda v: isinstance(v, (int, np.integer))
        and not isinstance(v, (bool, np.bool_))
        and v > 0
    ).all():
        raise ValueError("customer_id must be a positive integer")
    if ids.duplicated().any():
        raise ValueError("Duplicate customer_id in Gold")
    if not frame["snapshot_date"].map(lambda v: type(v) is date).all():
        raise ValueError("snapshot_date must be a non-null SQL date")
    if frame["snapshot_date"].nunique() != 1:
        raise ValueError("Gold must have one stable historical snapshot")
    labels = frame["churned"]
    if not labels.map(
        lambda v: isinstance(v, (int, np.integer))
        and not isinstance(v, (bool, np.bool_))
        and v in (0, 1)
    ).all():
        raise ValueError("churned must contain integer labels 0 or 1")
    return features, labels.to_numpy(dtype=int)


def load_gold(settings=None):
    import psycopg
    from psycopg import sql

    settings = settings or DatabaseSettings.from_env()
    with psycopg.connect(**asdict(settings), connect_timeout=10) as connection:
        connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        connection.execute("SET LOCAL statement_timeout = '60s'")
        columns = connection.execute(
            """
            select column_name, data_type, numeric_precision, numeric_scale
            from information_schema.columns
            where table_schema='analytics' and table_name='customer_churn_features'
        """
        ).fetchall()
        actual = {name: kind for name, kind, _, _ in columns}
        if actual != SQL_TYPES:
            raise ValueError(
                "Missing or incompatible analytics.customer_churn_features schema"
            )
        fee = next(row for row in columns if row[0] == "monthly_fee")
        if fee[2:] != (12, 2):
            raise ValueError("monthly_fee must be NUMERIC(12,2)")
        statement = sql.SQL(
            "SELECT {} FROM analytics.customer_churn_features ORDER BY customer_id"
        ).format(sql.SQL(", ").join(map(sql.Identifier, GOLD_COLUMNS)))
        frame = pd.DataFrame(
            connection.execute(statement).fetchall(), columns=GOLD_COLUMNS
        )
    validate_gold(frame)
    return frame


def describe_gold(frame):
    validate_gold(frame)
    return {
        "rows": len(frame),
        "features": list(FEATURES),
        "snapshot_date": frame["snapshot_date"].iloc[0].isoformat(),
        "class_counts": {
            str(k): int(v) for k, v in frame.churned.value_counts().sort_index().items()
        },
        "missing_values": int(frame.isna().sum().sum()),
        "categories": {k: sorted(frame[k].unique().tolist()) for k in CATEGORICAL},
        "recency_sentinel": 30,
        "caveat": (
            "Loaded Gold only; sentinel 30 is ambiguous with actual " "30-day recency."
        ),
    }
