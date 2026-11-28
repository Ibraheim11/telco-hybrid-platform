"""Read Kafka micro-batches with Spark and commit live events to PostgreSQL."""

import argparse
import logging
import os
import signal
from dataclasses import asdict
from functools import partial
from pathlib import Path

import psycopg

from app.config import DatabaseSettings
from kafka_demo.config import DEFAULT_TOPIC, topic_name
from kafka_demo.events import InvalidEvent, decode
from kafka_demo.persistence import (
    ConflictingEvent,
    configure_transaction,
    write_event,
)

TOPIC = DEFAULT_TOPIC
CONNECTOR = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
MAX_OFFSETS = 100
LOG = logging.getLogger(__name__)


def parse_record(row):
    event = decode(bytes(row.value) if row.value is not None else None)
    if row.key != event["event_id"].encode("utf-8"):
        raise InvalidEvent("Kafka key must match event_id")
    return event


def persist_batch(frame, batch_id, *, connect):
    # Spark owns the Kafka ranges. Consume one partition at a time on the driver
    # and keep one database transaction open across the entire micro-batch.
    with connect() as connection, connection.transaction():
        configure_transaction(connection)
        for row in frame.toLocalIterator(prefetchPartitions=False):
            location = f"{row.topic}[{row.partition}] offset {row.offset}"
            try:
                write_event(connection, parse_record(row))
            except (InvalidEvent, ConflictingEvent) as exc:
                raise RuntimeError(f"batch {batch_id}, {location}: {exc}") from exc
            except psycopg.Error as exc:
                raise RuntimeError(
                    f"batch {batch_id}, {location}: "
                    f"database failure ({exc.sqlstate or type(exc).__name__})"
                ) from exc
    LOG.info("PostgreSQL transaction committed for Spark batch %s", batch_id)


def make_spark():
    from pyspark.sql import SparkSession

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_SUBMIT_ARGS", "--driver-memory 512m pyspark-shell")
    builder = SparkSession.builder.master("local[1]").appName("telco-live-streaming")
    jars_dir = os.environ.get("SPARK_KAFKA_JARS_DIR")
    if jars_dir:
        jars = sorted(Path(jars_dir).glob("*.jar"))
        if not jars:
            raise ValueError(f"No Kafka connector jars in {jars_dir}")
        builder.config("spark.jars", ",".join(str(jar) for jar in jars))
    else:
        ivy_settings = Path(__file__).with_name("ivysettings.xml")
        builder.config("spark.jars.packages", CONNECTOR)
        builder.config("spark.jars.ivySettings", str(ivy_settings))
    session = (
        builder.config("spark.driver.memory", "512m")
        .config("spark.executor.memory", "512m")
        .config("spark.default.parallelism", "1")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.streaming.stopTimeout", "20000")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("WARN")
    return session


def start_query(session, brokers, checkpoint, sink, *, available_now):
    source = (
        session.readStream.format("kafka")
        .option("kafka.bootstrap.servers", brokers)
        .option("subscribe", topic_name())
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS)
        .load()
        .select("key", "value", "topic", "partition", "offset")
    )
    writer = source.writeStream.option("checkpointLocation", str(checkpoint))
    writer = (
        writer.trigger(availableNow=True)
        if available_now
        else writer.trigger(processingTime="10 seconds")
    )
    return writer.foreachBatch(sink).start()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--follow", action="store_true", help="keep processing until stopped"
    )
    parser.add_argument(
        "--checkpoint", type=Path, default=Path("runtime/spark-live/checkpoint")
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    db = asdict(DatabaseSettings.from_env())
    sink = partial(
        persist_batch,
        connect=partial(psycopg.connect, **db, autocommit=True, connect_timeout=3),
    )
    stopping = False

    def request_stop(signum, frame):
        nonlocal stopping
        stopping = True

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, request_stop)
    session = make_spark()
    try:
        if stopping:
            return
        query = start_query(
            session,
            os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
            args.checkpoint.resolve(),
            sink,
            available_now=not args.follow,
        )
        try:
            while not stopping and not query.awaitTermination(1):
                pass
        finally:
            if query.isActive:
                query.stop()
    finally:
        session.stop()


if __name__ == "__main__":
    main()
