from datetime import date

import pytest

from scripts.bronze import preserve_bronze
from scripts.raw_ingestion import load_raw
from scripts.validate_dataset import DAILY_COLUMNS, PROFILE_COLUMNS, validate_dataset
from spark.batch_etl import publish_silver, reconcile, source_schemas, transform

pytestmark = pytest.mark.spark


def frames(session, raw_rows):
    profiles, events = source_schemas()
    customers, _ = raw_rows
    records = [
        ("e1", 1, date(2026, 11, 9), 10.5, 1.0, 0, 0),
        ("e2", 1, date(2026, 11, 9), 2.5, 0.2, 1, 0),
        ("e3", 2, date(2026, 11, 11), 7.0, 0.3, 0, 1),
    ]
    return session.createDataFrame(customers, profiles), session.createDataFrame(
        records, events
    )


def test_actual_spark_aggregation_and_dedup(spark_session, raw_rows, sample_source):
    customers, events = frames(spark_session, raw_rows)
    profiles, daily = transform(customers, events.union(events.limit(1)))
    assert profiles.count() == 3  # includes inactive customer
    assert daily.count() == 2
    first = daily.filter("customer_id=1").first()
    assert first.event_count == 2
    assert first.usage_minutes == 13.0
    assert first.data_gb == pytest.approx(1.2)
    assert first.support_call == 1
    denominator = validate_dataset(sample_source)["daily_average_denominator"]
    assert first.usage_minutes / denominator == 6.5  # active-day denominator is 1
    assert reconcile(profiles, daily, validate_dataset(sample_source))["events"] == 3


def test_spark_rejects_conflicting_events(spark_session, raw_rows):
    from pyspark.sql import functions as F

    customers, events = frames(spark_session, raw_rows)
    conflict = events.limit(1).withColumn("usage_minutes", F.lit(999.0))
    with pytest.raises(ValueError, match="Conflicting duplicate"):
        transform(customers, events.union(conflict))


@pytest.mark.parametrize("bad_value", [-1.0, float("nan"), float("inf")])
def test_spark_rejects_invalid_usage(spark_session, raw_rows, bad_value):
    from pyspark.sql import functions as F

    customers, events = frames(spark_session, raw_rows)
    with pytest.raises(ValueError, match="Invalid usage_minutes"):
        transform(customers, events.withColumn("usage_minutes", F.lit(bad_value)))


@pytest.mark.postgres
def test_parquet_to_database_roundtrip(
    spark_session, sample_source, tmp_path, postgres_schema
):
    report = validate_dataset(sample_source)
    bronze = preserve_bronze(sample_source, tmp_path / "bronze", report)
    customers, daily, published = publish_silver(
        spark_session, bronze, tmp_path / "silver", report
    )
    _, _, reused = publish_silver(spark_session, bronze, tmp_path / "silver", report)
    assert published == reused
    assert published["counts"]["customers"] == 3
    assert published["counts"]["customer_days"] == 2
    connection, schema = postgres_schema

    def load():
        return load_raw(
            connection,
            customers.select(*PROFILE_COLUMNS).toLocalIterator(),
            daily.select(*DAILY_COLUMNS).toLocalIterator(),
            schema,
        )

    assert load()["daily_activity_inserted"] == 2
    assert load()["daily_activity_inserted"] == 0
