"""Durable, immutable writes to the existing raw.live_events table."""

from datetime import UTC, datetime

import psycopg


class ConflictingEvent(ValueError):
    """An event ID has already been stored with different values."""


INSERT = """
    INSERT INTO raw.live_events
        (event_id, customer_id, event_type, usage_minutes, data_gb,
         created_at, support_call, late_payment)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (event_id) DO NOTHING
    RETURNING event_id
"""
LOOKUP = """
    SELECT customer_id, event_type, usage_minutes, data_gb,
           created_at, support_call, late_payment
    FROM raw.live_events WHERE event_id = %s
"""


def utc_instant(timestamp):
    if timestamp.utcoffset() is None:
        raise ValueError("live timestamps require a UTC offset")
    return timestamp.astimezone(UTC)


def configure_transaction(connection):
    connection.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
    connection.execute("SET LOCAL synchronous_commit = on")
    connection.execute("SET LOCAL lock_timeout = '2s'")
    connection.execute("SET LOCAL statement_timeout = '5s'")


def write_event(connection, event):
    """Insert or verify one event within the caller's transaction."""
    event_id = event["event_id"]
    values = (
        event["customer_id"],
        event["event_type"],
        event["usage_minutes"],
        event["data_gb"],
        utc_instant(datetime.fromisoformat(event["created_at"])),
        event["support_call"],
        event["late_payment"],
    )
    inserted = connection.execute(INSERT, (event_id, *values)).fetchone()
    if inserted is None:
        # A separate READ COMMITTED statement sees a concurrent winner.
        existing = connection.execute(LOOKUP, (event_id,)).fetchone()
        if existing is not None:
            # TIMESTAMPTZ is returned in the PostgreSQL session timezone.
            existing = (*existing[:4], utc_instant(existing[4]), *existing[5:])
        if existing != values:
            raise ConflictingEvent("stored payload disagrees with event_id")
    return inserted is not None


def persist(connection, event):
    """Commit before returning, using a standalone autocommit connection."""
    if not connection.autocommit:
        raise ValueError("live writes require an autocommit connection")
    with connection.transaction():
        configure_transaction(connection)
        return write_event(connection, event)


def retryable(error):
    state = error.sqlstate
    if state:
        return state.startswith("08") or state in {
            "40001",
            "40P01",
            "53300",
            "55P03",
            "57014",
            "57P01",
            "57P02",
            "57P03",
        }
    # psycopg can lack SQLSTATE for transport and initial connection failures.
    return isinstance(error, psycopg.OperationalError)


def persist_with_retry(connect, event, stop, attempts=3):
    for attempt in range(attempts):
        if stop.is_set():
            return False
        try:
            with connect() as connection:
                persist(connection, event)
            return True
        except psycopg.Error as exc:
            if not retryable(exc) or attempt + 1 == attempts:
                raise
            if stop.wait(0.25 * (2**attempt)):
                return False
    return False
