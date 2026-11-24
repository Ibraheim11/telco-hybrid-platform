"""Validate the live PostgreSQL event contract at the Kafka boundary."""

import json
import re
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation

MAX_EVENT_BYTES = 4096
MAX_MEASURE = Decimal("1e300")
EVENT_TYPES = {"usage", "support", "late_payment"}
FIELDS = {
    "event_id",
    "customer_id",
    "event_type",
    "usage_minutes",
    "data_gb",
    "created_at",
}
OPTIONAL_FLAGS = {"support_call", "late_payment"}
TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])"
)


class InvalidEvent(ValueError):
    """The record cannot be interpreted as a live event."""


def unique_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise InvalidEvent("duplicate JSON field")
        result[key] = value
    return result


def measure(value):
    if type(value) not in (int, Decimal) or not 0 <= value <= MAX_MEASURE:
        raise InvalidEvent("measure must be a finite number between 0 and 1e300")
    return float(value)


def decode(payload):
    if not isinstance(payload, bytes) or not 0 < len(payload) <= MAX_EVENT_BYTES:
        raise InvalidEvent("expected a nonempty JSON value of at most 4096 bytes")
    try:
        record = json.loads(
            payload.decode("utf-8"),
            object_pairs_hook=unique_fields,
            parse_float=Decimal,
        )
    except InvalidEvent:
        raise
    except (ValueError, RecursionError, InvalidOperation) as exc:
        raise InvalidEvent("invalid UTF-8 JSON") from exc
    if not isinstance(record, dict) or set(record) - OPTIONAL_FLAGS != FIELDS:
        raise InvalidEvent("unexpected or missing live event fields")

    event_id = record["event_id"]
    if (
        not isinstance(event_id, str)
        or not event_id
        or len(event_id) > 128
        or event_id.strip() != event_id
        or any(ord(char) < 32 or 0xD800 <= ord(char) <= 0xDFFF for char in event_id)
    ):
        raise InvalidEvent("invalid event_id")
    customer_id = record["customer_id"]
    if type(customer_id) is not int or not 0 < customer_id < 2**63:
        raise InvalidEvent("customer_id must be a positive PostgreSQL bigint")
    event_type = record["event_type"]
    if not isinstance(event_type, str) or event_type not in EVENT_TYPES:
        raise InvalidEvent("invalid event_type")
    for field in ("usage_minutes", "data_gb"):
        record[field] = measure(record[field])
    for flag, kind in (("support_call", "support"), ("late_payment", "late_payment")):
        expected = int(event_type == kind)
        actual = record.get(flag, expected)
        if type(actual) is not int or actual != expected:
            raise InvalidEvent(f"{flag} disagrees with event_type")
        record[flag] = expected
    stamp = record["created_at"]
    if not isinstance(stamp, str) or not TIMESTAMP.fullmatch(stamp):
        raise InvalidEvent("created_at requires a timestamp with a UTC offset")
    try:
        record["created_at"] = datetime.fromisoformat(stamp).astimezone(UTC).isoformat()
    except (ValueError, OverflowError) as exc:
        raise InvalidEvent("invalid created_at") from exc
    return record


def encode(payload):
    record = decode(payload)
    value = json.dumps(
        record, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    if len(value) > MAX_EVENT_BYTES:
        raise InvalidEvent("normalized event exceeds 4096 bytes")
    return record["event_id"].encode("utf-8"), value
