"""Shared Kafka source contract; configuration resolution has no I/O."""

import os
import re

DEFAULT_TOPIC = "telco.activity.raw"


def topic_name():
    value = os.environ.get("KAFKA_TOPIC", DEFAULT_TOPIC)
    if value in (".", "..") or not re.fullmatch(r"[A-Za-z0-9._-]{1,249}", value):
        raise ValueError("KAFKA_TOPIC must be a valid single Kafka topic name")
    return value
