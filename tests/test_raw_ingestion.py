from datetime import date
from decimal import Decimal

import pytest

from scripts.raw_ingestion import load_raw

pytestmark = pytest.mark.postgres


def count(connection, schema, table):
    from psycopg import sql

    return connection.execute(
        sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(schema, table))
    ).fetchone()[0]


def test_load_and_identical_rerun_preserve_unrelated(postgres_schema, raw_rows):
    connection, schema = postgres_schema
    customers, daily = raw_rows
    extra = (99, 40, "Cairo", "Basic", "Annual", 1, Decimal("150"), 0, 0)
    load_raw(connection, [extra], [], schema)
    first = load_raw(connection, iter(customers), iter(daily), schema)
    second = load_raw(connection, iter(customers), iter(daily), schema)
    assert first["customers_inserted"] == 3
    assert first["daily_activity_inserted"] == 2
    assert second["customers_inserted"] == second["daily_activity_inserted"] == 0
    assert count(connection, schema, "customers") == 4
    assert count(connection, schema, "daily_activity") == 2


def test_conflicting_day_rolls_back_both_tables(postgres_schema, raw_rows):
    connection, schema = postgres_schema
    customers, daily = raw_rows
    load_raw(connection, customers, daily, schema)
    extra = (4, 40, "Cairo", "Basic", "Annual", 1, Decimal("150"), 0, 0)
    changed_day = (1, date(2026, 11, 9), 999.0, 1.2, 1, 0, 2)
    with pytest.raises(ValueError, match="different values"):
        load_raw(connection, [*customers, extra], [changed_day], schema)
    assert count(connection, schema, "customers") == 3
    assert count(connection, schema, "daily_activity") == 2


def test_foreign_key_failure_is_atomic(postgres_schema, raw_rows):
    import psycopg

    connection, schema = postgres_schema
    customers, _ = raw_rows
    orphan = (999, date(2026, 11, 9), 1.0, 0.0, 0, 0, 1)
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        load_raw(connection, customers, [orphan], schema)
    assert count(connection, schema, "customers") == 0


def test_float_roundoff_rerun_keeps_stored_values(postgres_schema, raw_rows):
    connection, schema = postgres_schema
    customers, daily = raw_rows
    load_raw(connection, customers, daily, schema)
    almost_equal = (1, date(2026, 11, 9), 13.000000000000002, 1.2, 1, 0, 2)
    assert (
        load_raw(connection, customers, [almost_equal], schema)[
            "daily_activity_inserted"
        ]
        == 0
    )
    assert count(connection, schema, "daily_activity") == 2
