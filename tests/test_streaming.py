import io
import json
from contextlib import contextmanager, nullcontext
from datetime import UTC, datetime, timedelta, timezone
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import psycopg
import pytest

from kafka_demo.__main__ import consume, publish
from kafka_demo.events import MAX_EVENT_BYTES, InvalidEvent, decode, encode
from kafka_demo.persistence import INSERT, LOOKUP, ConflictingEvent, persist

EVENT = {
    "event_id": "synthetic-1",
    "customer_id": 1,
    "event_type": "support",
    "usage_minutes": 2.5,
    "data_gb": 0.5,
    "created_at": "2026-11-09T03:00:00+02:00",
}
PAYLOAD = json.dumps(EVENT).encode()
KEY, VALUE = encode(PAYLOAD)


@pytest.mark.parametrize(
    "payload",
    [
        None,
        b"\xff",
        b'{"event_id":1,"event_id":2}',
        b"[" * 2000 + b"]" * 2000,
        b" " * (MAX_EVENT_BYTES + 1),
        *(
            json.dumps(EVENT | change).encode()
            for change in (
                {"customer_id": True},
                {"event_type": []},
                {"event_id": "bad\0id"},
                {"event_id": "\ud800"},
                {"created_at": "2026-11-09"},
                {"created_at": "2026-11-09T03:00:00+01:99"},
                {"activity_date": "2026-11-09"},
                {"support_call": 0},
                {"data_gb": float("nan")},
            )
        ),
    ],
)
def test_invalid_event_values(payload):
    with pytest.raises(InvalidEvent):
        decode(payload)


@pytest.mark.parametrize(
    "number", [b"-1e-400", b"-1", b"1e301", b"NaN", b"Infinity", b"-Infinity"]
)
def test_measure_rejects_negative_and_nonfinite_json_numbers(number):
    payload = PAYLOAD.replace(b'"usage_minutes": 2.5', b'"usage_minutes": ' + number)
    with pytest.raises(InvalidEvent, match="finite number"):
        encode(payload)


@pytest.mark.parametrize(
    ("number", "expected"),
    [
        (b"0", 0.0),
        (b"2.5", 2.5),
        (b"1e-400", 0.0),
        (b"9007199254740993", 9007199254740992.0),
    ],
)
def test_measure_normalizes_to_double_precision(number, expected):
    payload = PAYLOAD.replace(b'"usage_minutes": 2.5', b'"usage_minutes": ' + number)
    _, value = encode(payload)
    assert decode(value)["usage_minutes"] == expected


def test_producer_serializes_valid_events_and_waits_for_delivery():
    producer = Mock()
    producer.flush.return_value = 0
    producer.produce.side_effect = lambda *args, **kwargs: kwargs["on_delivery"](
        None, None
    )
    stream = io.BytesIO(PAYLOAD + b"\r\n" + PAYLOAD + b"\n")
    assert publish(producer, "events", stream, 1, Event()) == 1
    assert stream.readline() == PAYLOAD + b"\n"
    args, kwargs = producer.produce.call_args
    assert args == ("events",)
    assert kwargs["key"] == b"synthetic-1"
    assert decode(kwargs["value"]) == EVENT | {
        "created_at": "2026-11-09T01:00:00+00:00",
        "support_call": 1,
        "late_payment": 0,
    }
    producer.flush.assert_called_once_with(6)


def test_producer_bounds_reads_before_enqueueing():
    class Oversized:
        def readline(self, size):
            assert size == MAX_EVENT_BYTES + 2
            return b" " * size

    producer = Mock()
    with pytest.raises(InvalidEvent, match="line 1"):
        publish(producer, "events", Oversized(), 1, Event())
    producer.produce.assert_not_called()


def test_producer_stops_on_delivery_failure():
    producer = Mock()
    producer.flush.return_value = 1
    with pytest.raises(RuntimeError, match="delivery failed"):
        publish(producer, "events", io.BytesIO(PAYLOAD + b"\n" + PAYLOAD), 2, Event())
    assert producer.produce.call_count == 1


class FakeDatabase:
    autocommit = True

    def __init__(self):
        self.rows = {}
        self.pending = {}
        self.failures = 0
        self.commits = 0

    @contextmanager
    def transaction(self):
        try:
            yield
            if self.failures:
                self.failures -= 1
                raise psycopg.errors.SerializationFailure()
            self.rows.update(self.pending)
            self.commits += 1
        finally:
            self.pending.clear()

    def execute(self, statement, params=None):
        row = None
        if statement == INSERT and params[0] not in self.rows:
            self.pending[params[0]] = params[1:]
            row = (params[0],)
        elif statement == LOOKUP:
            row = self.rows.get(params[0])
        return SimpleNamespace(fetchone=lambda: row)


def message(value=VALUE, key=KEY, offset=0):
    return Mock(
        **{
            "topic.return_value": "events",
            "partition.return_value": 0,
            "offset.return_value": offset,
            "error.return_value": None,
            "key.return_value": key,
            "value.return_value": value,
        }
    )


def consumer_for(*messages):
    consumer = Mock()
    consumer.poll.side_effect = messages
    consumer.commit.return_value = [SimpleNamespace(error=None)]
    return consumer


def test_persistence_preserves_first_payload():
    database = FakeDatabase()
    event = decode(VALUE)
    assert persist(database, event)
    assert not persist(database, event)
    with pytest.raises(ConflictingEvent):
        persist(database, event | {"data_gb": 2.5})
    assert database.rows["synthetic-1"][3] == 0.5


@pytest.mark.parametrize(
    ("utc_hour", "session_timezone"),
    [
        (5, timezone(timedelta(hours=2))),
        (5, ZoneInfo("America/New_York")),
        (6, ZoneInfo("America/New_York")),
    ],
)
def test_duplicate_matches_absolute_instant(utc_hour, session_timezone):
    database = FakeDatabase()
    instant = datetime(2026, 11, 1, utc_hour, 30, tzinfo=UTC)
    event = decode(VALUE) | {"created_at": instant.isoformat()}
    assert persist(database, event)
    row = database.rows[EVENT["event_id"]]
    session_timestamp = instant.astimezone(session_timezone)
    database.rows[EVENT["event_id"]] = (*row[:4], session_timestamp, *row[5:])
    assert not persist(database, event)
    assert not persist(database, event | {"created_at": session_timestamp.isoformat()})
    assert len(database.rows) == 1


def test_conflict_in_repeated_local_hour_does_not_acknowledge_offset():
    database = FakeDatabase()
    event = decode(VALUE) | {"created_at": "2026-11-01T05:30:00+00:00"}
    assert persist(database, event)
    row = database.rows[EVENT["event_id"]]
    session_timestamp = row[4].astimezone(ZoneInfo("America/New_York"))
    database.rows[EVENT["event_id"]] = (*row[:4], session_timestamp, *row[5:])
    _, conflict = encode(
        json.dumps(event | {"created_at": "2026-11-01T01:30:00-05:00"}).encode()
    )
    consumer = consumer_for(message(value=conflict), message(offset=1))
    with pytest.raises(RuntimeError, match="stored payload disagrees.*unacknowledged"):
        consume(consumer, lambda: nullcontext(database), Event())
    consumer.commit.assert_not_called()
    assert consumer.poll.call_count == 1
    assert database.commits == 1


def test_persistence_rejects_naive_timestamp():
    database = FakeDatabase()
    event = decode(VALUE) | {"created_at": "2026-11-01T05:30:00"}
    with pytest.raises(ValueError, match="UTC offset"):
        persist(database, event)
    assert database.rows == {}


def test_restart_after_offset_failure_replays_without_second_insert():
    database = FakeDatabase()
    first = message()
    consumer = consumer_for(first)
    consumer.commit.side_effect = RuntimeError("temporarily unavailable")

    with pytest.raises(RuntimeError, match="database committed"):
        consume(consumer, lambda: nullcontext(database), Event(), limit=1)
    assert database.commits == 1
    assert len(database.rows) == 1

    restarted = consumer_for(first, message(offset=1))

    def commit(message, asynchronous):
        assert database.commits == message.offset() + 2
        assert len(database.rows) == 1
        assert asynchronous is False
        return [SimpleNamespace(error=None)]

    restarted.commit.side_effect = commit
    assert consume(restarted, lambda: nullcontext(database), Event(), limit=2) == 2


def test_database_failure_retries_then_leaves_offset_unacknowledged():

    database = FakeDatabase()
    database.failures = 3
    consumer = consumer_for(message(), message(offset=1))
    stop = Mock()
    stop.is_set.return_value = False
    stop.wait.return_value = False
    connect = Mock(side_effect=lambda: nullcontext(database))
    with pytest.raises(RuntimeError, match="40001.*unacknowledged"):
        consume(consumer, connect, stop)
    assert connect.call_count == 3
    assert [call.args[0] for call in stop.wait.call_args_list] == [0.25, 0.5]
    assert database.rows == {}
    consumer.commit.assert_not_called()
    assert consumer.poll.call_count == 1


@pytest.mark.parametrize("poison", [message(b"bad JSON"), message(key=b"wrong")])
def test_poison_stops_before_following_records(poison):
    consumer = consumer_for(poison, message(offset=1))
    connect = Mock()
    with pytest.raises(RuntimeError, match=r"events\[0\] offset 0: .*unacknowledged"):
        consume(consumer, connect, Event())
    connect.assert_not_called()
    consumer.commit.assert_not_called()
    assert consumer.poll.call_count == 1


def test_graceful_stop_after_persist_acknowledges_in_flight_record():
    database = FakeDatabase()
    consumer = consumer_for(message())
    stop = Event()

    @contextmanager
    def connect():
        yield database
        stop.set()

    assert consume(consumer, connect, stop) == 1
    assert database.commits == 1
    consumer.commit.assert_called_once()
    consumer.poll.assert_called_once_with(0.25)


def test_consumer_cli_accepts_bounded_native_fetch_settings(monkeypatch):
    import sys

    pytest.importorskip("confluent_kafka")
    from kafka_demo import __main__ as cli

    monkeypatch.setenv("POSTGRES_PASSWORD", "synthetic-test-only")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:1")
    monkeypatch.setattr(sys, "argv", ["kafka_demo", "consume", "--max-events", "1"])
    monkeypatch.setattr(cli.signal, "signal", Mock())
    consume_records = Mock(return_value=0)
    monkeypatch.setattr(cli, "consume", consume_records)
    assert cli.main() == 0
    consume_records.assert_called_once()
