import json
import os
from contextlib import nullcontext
from dataclasses import asdict
from datetime import UTC, datetime
from functools import partial
from types import SimpleNamespace

import psycopg
import pytest

from app.config import DatabaseSettings
from kafka_demo.events import InvalidEvent
from spark.streaming_processor import (
    TOPIC,
    make_spark,
    parse_record,
    persist_batch,
    start_query,
)

INSTANT = datetime(2026, 11, 9, 1, tzinfo=UTC)


def record(event_id="support-1", offset=0, **changes):
    event = {
        "event_id": event_id,
        "customer_id": 1,
        "event_type": "support",
        "usage_minutes": 2.5,
        "data_gb": 0.5,
        "created_at": "2026-11-09T03:00:00+02:00",
    } | changes
    return SimpleNamespace(
        key=bytearray(event_id.encode()),
        value=bytearray(json.dumps(event).encode()),
        topic=TOPIC,
        partition=0,
        offset=offset,
    )


class Frame:
    def __init__(self, *rows):
        self.rows = rows

    def toLocalIterator(self, *, prefetchPartitions):
        assert not prefetchPartitions
        return iter(self.rows)


@pytest.mark.parametrize(
    ("kind", "flags"),
    [("usage", (0, 0)), ("support", (1, 0)), ("late_payment", (0, 1))],
)
def test_spark_binary_record_contract(kind, flags):
    event = parse_record(record(event_type=kind))
    assert event == {
        "event_id": "support-1",
        "customer_id": 1,
        "event_type": kind,
        "usage_minutes": 2.5,
        "data_gb": 0.5,
        "created_at": INSTANT.isoformat(),
        "support_call": flags[0],
        "late_payment": flags[1],
    }


@pytest.mark.parametrize(
    "changes",
    [
        {"usage_minutes": -1},
        {"data_gb": float("inf")},
        {"data_gb": float("nan")},
        {"created_at": "2026-11-09T03:00:00"},
        {"created_at": "2026-02-30T03:00:00Z"},
        {"support_call": 0},
        {"unrecognized": True},
    ],
)
def test_spark_rejects_invalid_payload_fields(changes):
    with pytest.raises(InvalidEvent):
        parse_record(record(**changes))


@pytest.mark.parametrize(
    ("field", "value"), [("key", None), ("key", b"wrong"), ("value", None)]
)
def test_spark_rejects_invalid_kafka_envelope(field, value):
    row = record()
    setattr(row, field, value)
    with pytest.raises(InvalidEvent):
        parse_record(row)


def test_spark_propagates_database_commit_failure():
    from test_streaming import FakeDatabase

    database = FakeDatabase()
    database.failures = 1
    with pytest.raises(psycopg.errors.SerializationFailure):
        persist_batch(Frame(record()), 0, connect=lambda: nullcontext(database))
    assert database.rows == {}


@pytest.mark.skipif(
    os.environ.get("TELCO_TEST_SPARK_STREAMING") != "1",
    reason="Requires a disposable Kafka topic and pristine PostgreSQL database",
)
def test_kafka_spark_postgres_recovery(tmp_path):
    from confluent_kafka import Consumer, Producer, TopicPartition
    from confluent_kafka.admin import AdminClient
    from pyspark.errors import StreamingQueryException

    brokers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    config = {"bootstrap.servers": brokers}
    admin = AdminClient(config)
    earliest = admin.list_topics(TOPIC, timeout=10).topics[TOPIC]
    assert earliest.error is None and list(earliest.partitions) == [0]
    consumer = Consumer(config | {"group.id": "phase65-smoke-watermarks"})
    try:
        assert consumer.get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=10) == (
            0,
            0,
        )
    finally:
        consumer.close()

    connect = partial(
        psycopg.connect,
        **asdict(DatabaseSettings.from_env()),
        autocommit=True,
        connect_timeout=3,
    )
    with connect() as db:
        assert db.execute("SELECT count(*) FROM raw.customers").fetchone() == (0,)
        assert db.execute("SELECT count(*) FROM raw.live_events").fetchone() == (0,)
        db.execute(
            """
            INSERT INTO raw.customers VALUES (1, 35, 'Cairo', 'Basic', 'Monthly',
                                               12, 200, 1, 0)
            """
        )
        db.execute(
            "INSERT INTO raw.daily_activity VALUES (1, '2026-11-09', 9, 2, 0, 0, 1)"
        )
        db.execute("CREATE TABLE analytics.customer_churn_features (sentinel int)")
        db.execute("INSERT INTO analytics.customer_churn_features VALUES (42)")

    producer = Producer(config | {"message.timeout.ms": 5000})

    def send(*rows):
        deliveries = []
        for row in rows:
            producer.produce(
                TOPIC,
                key=bytes(row.key),
                value=bytes(row.value),
                on_delivery=lambda error, _: deliveries.append(error),
            )
        assert producer.flush(10) == 0 and deliveries == [None] * len(rows)

    def stored():
        with connect() as db:
            return db.execute(
                """
                SELECT event_id, customer_id, event_type, usage_minutes, data_gb,
                       created_at, support_call, late_payment
                FROM raw.live_events ORDER BY event_id
                """
            ).fetchall()

    checkpoint = tmp_path / "checkpoint"
    sink = partial(persist_batch, connect=connect)
    session = make_spark()

    def run(writer=sink):
        query = start_query(session, brokers, checkpoint, writer, available_now=True)
        try:
            assert query.awaitTermination(60)
        finally:
            if query.isActive:
                query.stop()

    support = ("support-1", 1, "support", 2.5, 0.5, INSTANT, 1, 0)
    payment = ("payment-1", 1, "late_payment", 2.5, 0.5, INSTANT, 0, 1)
    usage = ("usage-1", 1, "usage", 2.5, 0.5, INSTANT, 0, 0)
    try:
        send(record(), record("payment-1", event_type="late_payment"))
        run()
        assert stored() == [payment, support]
        assert (checkpoint / "commits/0").exists()

        # Restart with a retained checkpoint and a new Kafka duplicate.
        send(record(created_at=INSTANT.isoformat()))
        run()
        assert stored() == [payment, support]
        assert (checkpoint / "commits/1").exists()
        last_offset = (checkpoint / "offsets/1").read_text().splitlines()[-1]
        assert json.loads(last_offset) == {TOPIC: {"0": 3}}

        send(record("usage-1", event_type="usage"))

        def fail_after_postgres(frame, batch_id):
            sink(frame, batch_id)
            raise RuntimeError("synthetic failure after PostgreSQL commit")

        with pytest.raises(StreamingQueryException, match="after PostgreSQL commit"):
            run(fail_after_postgres)
        assert stored() == [payment, support, usage]
        assert (checkpoint / "offsets/2").exists()
        assert not (checkpoint / "commits/2").exists()
        run()
        assert (checkpoint / "commits/2").exists()
        assert stored() == [payment, support, usage]

        with pytest.raises(RuntimeError, match=r"offset 1: stored payload disagrees"):
            sink(Frame(record("rolled-back"), record(offset=1, data_gb=9)), 99)
        assert stored() == [payment, support, usage]

        send(record("verify-rollback"), record("missing", customer_id=999))
        with pytest.raises(StreamingQueryException, match=r"offset 5: .*23503"):
            run()
        assert (checkpoint / "offsets/3").exists()
        assert not (checkpoint / "commits/3").exists()
        assert stored() == [payment, support, usage]
        with connect() as db:
            db.execute(
                "INSERT INTO raw.customers VALUES "
                "(999, 35, 'Cairo', 'Basic', 'Monthly', 12, 200, 1, 0)"
            )
        run()
        assert (checkpoint / "commits/3").exists()
        expected = [
            ("missing", 999, *support[2:]),
            payment,
            support,
            usage,
            ("verify-rollback", 1, *support[2:]),
        ]
        assert stored() == expected

        poison = record("poison")
        poison.value = b"{invalid"
        send(record("also-rolled-back"), poison, record("after-poison"))
        for _ in range(2):
            with pytest.raises(
                StreamingQueryException, match=r"telco\.activity\.raw\[0\] offset 7"
            ):
                run()
            assert (checkpoint / "offsets/4").exists()
            assert not (checkpoint / "commits/4").exists()
            assert stored() == expected

        with connect() as db:
            assert db.execute(
                "SELECT usage_minutes FROM raw.daily_activity"
            ).fetchall() == [(9.0,)]
            assert db.execute(
                "SELECT * FROM analytics.customer_churn_features"
            ).fetchall() == [(42,)]
            assert db.execute(
                "SELECT count(*) FROM serving.predictions"
            ).fetchone() == (0,)
    finally:
        session.stop()
