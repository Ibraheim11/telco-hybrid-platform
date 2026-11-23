"""Validated immutable Bronze -> real PySpark Silver -> atomic PostgreSQL raw."""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
from uuid import uuid4

from app.config import ROOT, DatabaseSettings
from scripts.bronze import input_fingerprint, preserve_bronze
from scripts.silver_completion import read_completion, write_completion
from scripts.validate_dataset import (
    CATEGORIES,
    DAILY_COLUMNS,
    EVENT_COLUMNS,
    PROFILE_COLUMNS,
    file_hash,
    validate_dataset,
)


def make_spark():
    from pyspark.sql import SparkSession

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_SUBMIT_ARGS", "--driver-memory 512m pyspark-shell")
    session = (
        SparkSession.builder.master("local[1]")
        .appName("telco-historical-batch")
        .config("spark.driver.memory", "512m")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "1")
        .config("spark.rpc.netty.dispatcher.numThreads", "2")
        .config("spark.shuffle.io.clientThreads", "2")
        .config("spark.shuffle.io.serverThreads", "2")
        .config("spark.sql.files.maxPartitionBytes", str(16 * 1024 * 1024))
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.memory.fraction", "0.4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", "file:///tmp/telco-spark-warehouse")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("WARN")
    return session


def source_schemas():
    from pyspark.sql import types as T

    profile_types = [
        T.LongType(),
        T.ShortType(),
        *[T.StringType()] * 3,
        T.IntegerType(),
        T.DecimalType(12, 2),
        T.ShortType(),
        T.ShortType(),
    ]
    event_types = [
        T.StringType(),
        T.LongType(),
        T.DateType(),
        T.DoubleType(),
        T.DoubleType(),
        T.IntegerType(),
        T.IntegerType(),
    ]
    return tuple(
        T.StructType(
            [T.StructField(name, kind, True) for name, kind in zip(names, kinds)]
        )
        for names, kinds in (
            (PROFILE_COLUMNS, profile_types),
            (EVENT_COLUMNS, event_types),
        )
    )


def transform(profiles, activity):
    """Validate typed DataFrames, collapse exact repeats, aggregate customer-days."""
    from functools import reduce

    from pyspark.sql import functions as F

    def reject(frame, predicate, message):
        if frame.filter(predicate).limit(1).count():
            raise ValueError(message)

    reject(
        profiles,
        reduce(lambda a, b: a | b, (F.col(k).isNull() for k in PROFILE_COLUMNS)),
        "Null profile field",
    )
    for key, allowed in CATEGORIES.items():
        reject(profiles, ~F.col(key).isin(sorted(allowed)), f"Invalid profile {key}")
    reject(
        profiles,
        (F.col("customer_id") <= 0)
        | (F.col("age") < 0)
        | (F.col("tenure_months") < 0)
        | (F.col("monthly_fee") < 0)
        | ~F.col("autopay").isin(0, 1)
        | ~F.col("churned").isin(0, 1),
        "Invalid profile numeric/binary value",
    )
    reject(
        profiles.groupBy("customer_id").count(),
        F.col("count") > 1,
        "Duplicate customer_id",
    )
    reject(
        activity,
        reduce(lambda a, b: a | b, (F.col(k).isNull() for k in EVENT_COLUMNS)),
        "Null activity field",
    )
    reject(
        activity,
        (F.length("event_id") == 0)
        | (F.trim("event_id") != F.col("event_id"))
        | (F.col("customer_id") <= 0)
        | ~F.col("support_call").isin(0, 1)
        | ~F.col("late_payment").isin(0, 1),
        "Invalid event ID/customer/flag",
    )
    for key in ("usage_minutes", "data_gb"):
        reject(
            activity,
            (F.col(key) < 0) | F.isnan(key) | (F.col(key) >= float("inf")),
            f"Invalid {key}",
        )
    if "_file_date" in activity.columns:
        reject(
            activity,
            F.col("_file_date").isNull()
            | (F.col("_file_date") != F.col("activity_date")),
            "Activity date differs from filename",
        )
    if (
        activity.join(profiles.select("customer_id"), "customer_id", "left_anti")
        .limit(1)
        .count()
    ):
        raise ValueError("Activity references unknown customer_id")
    # Equal typed payloads collapse; differing payloads sharing an ID are rejected.
    # Thus there is no arbitrary 'first record wins' deduplication.
    events = activity.select(*EVENT_COLUMNS).dropDuplicates(list(EVENT_COLUMNS))
    reject(
        events.groupBy("event_id").count(),
        F.col("count") > 1,
        "Conflicting duplicate event_id",
    )
    daily = events.groupBy("customer_id", "activity_date").agg(
        F.sum("usage_minutes").alias("usage_minutes"),
        F.sum("data_gb").alias("data_gb"),
        F.sum("support_call").alias("support_call"),
        F.sum("late_payment").alias("late_payment"),
        F.count("*").alias("event_count"),
    )
    for key in ("usage_minutes", "data_gb"):
        reject(
            daily,
            F.isnan(key) | (F.col(key) >= float("inf")),
            f"Customer-day {key} sum is not finite",
        )
    reject(
        daily,
        F.col("event_count") > 2**31 - 1,
        "Customer-day exceeds PostgreSQL integer range",
    )
    daily = daily.select(
        "customer_id",
        "activity_date",
        "usage_minutes",
        "data_gb",
        F.col("support_call").cast("int").alias("support_call"),
        F.col("late_payment").cast("int").alias("late_payment"),
        F.col("event_count").cast("int").alias("event_count"),
    )
    return profiles.select(*PROFILE_COLUMNS), daily


def reconcile(customers, daily, report):
    from pyspark.sql import functions as F

    count = customers.count()
    summary = (
        daily.agg(
            F.count("*").alias("customer_days"),
            F.sum("event_count").alias("events"),
            *(F.sum(k).alias(k) for k in EVENT_COLUMNS[3:]),
        )
        .first()
        .asDict()
    )
    if count != report["profile_rows"] or summary["events"] != report["unique_events"]:
        raise ValueError("Silver profile/event count reconciliation failed")
    for key in EVENT_COLUMNS[3:]:
        if not math.isfinite(float(summary[key])) or not math.isclose(
            float(summary[key]),
            float(report["unique_event_totals"][key]),
            rel_tol=1e-10,
            abs_tol=1e-5,
        ):
            raise ValueError(f"Silver reconciliation failed for {key}")
    return {"customers": count, **summary}


def silver_fingerprint(report):
    code = [
        ROOT / "spark/batch_etl.py",
        ROOT / "scripts/validate_dataset.py",
        ROOT / "scripts/silver_completion.py",
        ROOT / "uv.lock",
    ]
    digest = hashlib.sha256(input_fingerprint(report).encode())
    for path in code:
        digest.update(path.read_bytes())
    return digest.hexdigest()


def publish_silver(session, bronze: Path, silver: Path, report: dict):
    from pyspark.sql import functions as F

    destination = silver / silver_fingerprint(report)
    marker = destination / "completed.json"
    result = read_completion(marker, report)
    if result is not None:
        attempt = destination / result["attempt"]
        customers = session.read.parquet(str(attempt / "customers"))
        daily = session.read.parquet(str(attempt / "daily_activity"))
        if reconcile(customers, daily, report) != result["counts"]:
            raise ValueError("Existing Silver count reconciliation differs")
        return customers, daily, result
    profile_schema, event_schema = source_schemas()
    reader = (
        session.read.option("header", True)
        .option("mode", "FAILFAST")
        .option("enforceSchema", False)
    )
    customers = reader.schema(profile_schema).csv(str(bronze / "customer_profiles.csv"))
    activity = reader.schema(event_schema).csv(
        [
            str(bronze / name)
            for name in sorted(report["files"])
            if name.startswith("activity_")
        ]
    )
    activity = activity.withColumn(
        "_file_date",
        F.to_date(
            F.regexp_extract(
                F.input_file_name(), r"activity_(\d{4}-\d{2}-\d{2})\.csv$", 1
            )
        ),
    )
    customers, daily = transform(customers, activity)
    attempt = destination / f"attempt-{uuid4().hex}"
    # Never overwrite/delete old outputs, including incomplete attempts.
    customers.repartition(2).write.mode("errorifexists").parquet(
        str(attempt / "customers")
    )
    daily.repartition(8).write.mode("errorifexists").parquet(
        str(attempt / "daily_activity")
    )
    customers = session.read.parquet(str(attempt / "customers"))
    daily = session.read.parquet(str(attempt / "daily_activity"))
    counts = reconcile(customers, daily, report)
    if any(
        file_hash(bronze / name) != info["sha256"]
        for name, info in report["files"].items()
    ):
        raise ValueError("Bronze changed during Spark processing; output not published")
    result = {
        "attempt": attempt.name,
        "counts": counts,
        "validation": report,
        "parquet_files": {
            str(p.relative_to(attempt)): file_hash(p)
            for p in sorted(attempt.rglob("*.parquet"))
        },
    }
    write_completion(marker, result)
    return customers, daily, result


def run_batch(
    source: Path, bronze: Path, silver: Path, *, expect_supplied=False, load=False
):
    locations = [p.resolve() for p in (source, bronze, silver)]
    for left in locations:
        for right in locations:
            if left != right and (left in right.parents or right in left.parents):
                raise ValueError(
                    "Source, Bronze and Silver directories must not overlap"
                )
    if len(set(locations)) != 3:
        raise ValueError("Source, Bronze and Silver must be different directories")
    report = validate_dataset(source, expect_supplied)
    if not report["valid"]:
        raise ValueError(json.dumps(report, indent=2))
    preserved = preserve_bronze(source, bronze, report)
    session = make_spark()
    try:
        customers, daily, result = publish_silver(session, preserved, silver, report)
        output = {"bronze": str(preserved), "silver": result}
        if load:
            from dataclasses import asdict

            import psycopg

            from scripts.raw_ingestion import load_raw

            with psycopg.connect(
                **asdict(DatabaseSettings.from_env()), connect_timeout=10
            ) as connection:
                output["database"] = load_raw(
                    connection,
                    customers.select(*PROFILE_COLUMNS).toLocalIterator(
                        prefetchPartitions=False
                    ),
                    daily.select(*DAILY_COLUMNS).toLocalIterator(
                        prefetchPartitions=False
                    ),
                )
        return output
    finally:
        session.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=ROOT / "data/source")
    parser.add_argument("--bronze", type=Path, default=ROOT / "data/bronze")
    parser.add_argument("--silver", type=Path, default=ROOT / "data/silver")
    parser.add_argument("--expect-supplied", action="store_true")
    parser.add_argument(
        "--load", action="store_true", help="Atomically insert into PostgreSQL raw"
    )
    args = parser.parse_args()
    print(
        json.dumps(
            run_batch(
                args.source,
                args.bronze,
                args.silver,
                expect_supplied=args.expect_supplied,
                load=args.load,
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
