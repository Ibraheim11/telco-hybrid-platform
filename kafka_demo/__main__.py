"""Opt-in host-side Kafka producer and PostgreSQL consumer."""

import argparse
import logging
import os
import signal
import time
from dataclasses import asdict

import psycopg

from app.config import DatabaseSettings
from kafka_demo.config import topic_name
from kafka_demo.events import MAX_EVENT_BYTES, InvalidEvent, decode, encode
from kafka_demo.persistence import ConflictingEvent, persist_with_retry

LOG = logging.getLogger(__name__)
MAX_RECORDS = 1000


class Shutdown:
    # The signal handler only assigns a flag on the main thread.
    requested = False

    def is_set(self):
        return self.requested

    def wait(self, seconds):
        if not self.requested:
            time.sleep(seconds)
        return self.requested


def kafka_settings():
    return {
        "bootstrap.servers": os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"
        ),
        "allow.auto.create.topics": False,
        "socket.timeout.ms": 5000,
    }


def publish(producer, topic, stream, limit, stop):
    """Read one bounded JSON line and wait for its broker acknowledgement."""
    count = 0
    for line in range(1, limit + 1):
        if stop.is_set():
            break
        payload = stream.readline(MAX_EVENT_BYTES + 2)
        if not payload:
            break
        try:
            key, value = encode(payload.removesuffix(b"\n").removesuffix(b"\r"))
        except InvalidEvent as exc:
            raise InvalidEvent(f"line {line}: {exc}") from exc
        delivery = []

        def delivered(error, message):
            delivery.append(error)

        producer.produce(topic, key=key, value=value, on_delivery=delivered)
        if producer.flush(6) or not delivery or delivery[0] is not None:
            raise RuntimeError(f"line {line}: delivery failed or is uncertain")
        count += 1
    return count


def consume(consumer, connect, stop, limit=None, idle_timeout=None):
    """Process sequentially and commit the exact processed record's next offset."""
    count = 0
    last_record = time.monotonic()
    while not stop.is_set() and (limit is None or count < limit):
        message = consumer.poll(0.25)
        if stop.is_set():
            break
        if message is None:
            if (
                idle_timeout is not None
                and time.monotonic() - last_record >= idle_timeout
            ):
                break
            continue
        if message.error() is not None:
            raise RuntimeError(f"Kafka poll failed: {message.error()}")
        location = f"{message.topic()}[{message.partition()}] offset {message.offset()}"
        try:
            event = decode(message.value())
            if message.key() != event["event_id"].encode("utf-8"):
                raise InvalidEvent("Kafka key must match event_id")
            if not persist_with_retry(connect, event, stop):
                break
        except (InvalidEvent, ConflictingEvent) as exc:
            raise RuntimeError(f"{location}: {exc}; offset unacknowledged") from exc
        except psycopg.Error as exc:
            raise RuntimeError(
                f"{location}: database failure ({exc.sqlstate or type(exc).__name__}); "
                "offset unacknowledged"
            ) from exc
        try:
            offsets = consumer.commit(message=message, asynchronous=False)
        except Exception as exc:
            raise RuntimeError(
                f"{location}: database committed; offset acknowledgement uncertain"
            ) from exc
        if not offsets or len(offsets) != 1 or offsets[0].error is not None:
            raise RuntimeError(
                f"{location}: database committed; offset acknowledgement uncertain"
            )
        count += 1
        last_record = time.monotonic()
    return count


def record_limit(value):
    count = int(value)
    if not 1 <= count <= MAX_RECORDS:
        raise argparse.ArgumentTypeError(f"expected 1 through {MAX_RECORDS}")
    return count


def main(argv=None):
    from confluent_kafka import Consumer, KafkaException, Producer

    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    producer = commands.add_parser("produce")
    producer.add_argument("file")
    producer.add_argument("--max-events", required=True, type=record_limit)
    consumer = commands.add_parser("consume")
    consumer.add_argument("--max-events", type=record_limit)
    consumer.add_argument("--idle-timeout", type=record_limit, help="seconds")
    consumer.add_argument(
        "--from-earliest",
        action="store_true",
        help="start from the first retained offset when no usable offset exists",
    )
    args = parser.parse_args(argv)
    if args.command == "consume" and args.from_earliest and args.max_events is None:
        parser.error("--from-earliest requires --max-events")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    stop = Shutdown()

    def request_stop(signum, frame):
        stop.requested = True

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, request_stop)
    topic = topic_name()
    settings = kafka_settings()

    try:
        if args.command == "produce":
            client = Producer(
                {
                    **settings,
                    "enable.idempotence": True,
                    "message.timeout.ms": 5000,
                    "queue.buffering.max.messages": 1,
                    "queue.buffering.max.kbytes": 16,
                    "message.max.bytes": 16384,
                }
            )
            with open(args.file, "rb") as stream:
                count = publish(client, topic, stream, args.max_events, stop)
            LOG.info("Broker acknowledged %d events", count)
        else:
            db = asdict(DatabaseSettings.from_env())
            client = Consumer(
                {
                    **settings,
                    "group.id": os.environ.get(
                        "KAFKA_GROUP_ID", "telco-live-postgres-v1"
                    ),
                    "enable.auto.commit": False,
                    "enable.auto.offset.store": False,
                    "auto.offset.reset": "earliest" if args.from_earliest else "error",
                    "queued.min.messages": 1,
                    "queued.max.messages.kbytes": 64,
                    "fetch.message.max.bytes": 16384,
                    "message.max.bytes": 16384,
                    "fetch.max.bytes": 65536,
                    "receive.message.max.bytes": 131072,
                    "max.poll.interval.ms": 120000,
                }
            )
            try:
                client.subscribe([topic])
                count = consume(
                    client,
                    lambda: psycopg.connect(**db, autocommit=True, connect_timeout=3),
                    stop,
                    args.max_events,
                    args.idle_timeout,
                )
            finally:
                client.close()
            LOG.info("Acknowledged %d offsets", count)
    except (OSError, ValueError, RuntimeError, KafkaException) as exc:
        LOG.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
