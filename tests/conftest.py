import csv
import os
from dataclasses import asdict
from datetime import date
from decimal import Decimal
from uuid import uuid4

import pytest

from app.config import DatabaseSettings
from scripts.validate_dataset import EVENT_COLUMNS, PROFILE_COLUMNS


@pytest.fixture
def sample_source(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    files = {
        "customer_profiles.csv": (
            PROFILE_COLUMNS,
            [
                [1, 35, "Cairo", "Basic", "Monthly", 12, "200", 1, 0],
                [2, 50, "Alex", "Plus", "Annual", 24, "250", 0, 1],
                [3, 25, "Delta", "Basic", "Annual", 6, "150", 1, 0],
            ],
        ),
        "activity_2026-11-09.csv": (
            EVENT_COLUMNS,
            [
                ["e1", 1, "2026-11-09", "10.5", "1.0", 0, 0],
                ["e2", 1, "2026-11-09", "2.5", "0.2", 1, 0],
            ],
        ),
        "activity_2026-11-11.csv": (
            EVENT_COLUMNS,
            [
                ["e3", 2, "2026-11-11", "7.0", "0.3", 0, 1],
            ],
        ),
    }
    for name, (header, records) in files.items():
        with (source / name).open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(header)
            writer.writerows(records)
    return source


@pytest.fixture
def raw_rows():
    return (
        [
            (1, 35, "Cairo", "Basic", "Monthly", 12, Decimal("200"), 1, 0),
            (2, 50, "Alex", "Plus", "Annual", 24, Decimal("250"), 0, 1),
            (3, 25, "Delta", "Basic", "Annual", 6, Decimal("150"), 1, 0),
        ],
        [
            (1, date(2026, 11, 9), 13.0, 1.2, 1, 0, 2),
            (2, date(2026, 11, 11), 7.0, 0.3, 0, 1, 1),
        ],
    )


@pytest.fixture(scope="session")
def spark_session():
    if os.environ.get("TELCO_TEST_SPARK") != "1":
        pytest.skip("Set TELCO_TEST_SPARK=1 in a Java/PySpark environment")
    from spark.batch_etl import make_spark

    session = make_spark()
    yield session
    session.stop()


@pytest.fixture
def postgres_schema():
    if os.environ.get("TELCO_TEST_POSTGRES") != "1":
        pytest.skip("Set TELCO_TEST_POSTGRES=1 with explicit database settings")
    import psycopg
    from psycopg import sql

    with psycopg.connect(
        **asdict(DatabaseSettings.from_env()), connect_timeout=10
    ) as connection:
        with connection.transaction(force_rollback=True):
            schema = f"test_phase2_{uuid4().hex}"
            connection.execute(
                sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema))
            )
            for table in ("customers", "daily_activity"):
                connection.execute(
                    sql.SQL("CREATE TABLE {} (LIKE {} INCLUDING ALL)").format(
                        sql.Identifier(schema, table), sql.Identifier("raw", table)
                    )
                )
            connection.execute(
                sql.SQL(
                    "ALTER TABLE {} ADD FOREIGN KEY (customer_id) "
                    "REFERENCES {} (customer_id)"
                ).format(
                    sql.Identifier(schema, "daily_activity"),
                    sql.Identifier(schema, "customers"),
                )
            )
            yield connection, schema
