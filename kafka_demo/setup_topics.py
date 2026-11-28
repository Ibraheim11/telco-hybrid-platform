"""Create the development topic without changing an existing topic or its data."""

from kafka_demo.__main__ import kafka_settings
from kafka_demo.config import topic_name


def setup(admin, topic):
    from confluent_kafka import KafkaException
    from confluent_kafka.admin import NewTopic

    metadata = admin.list_topics(timeout=10)
    if topic not in metadata.topics:
        future = admin.create_topics(
            [NewTopic(topic, num_partitions=1, replication_factor=1)],
            request_timeout=10,
        )[topic]
        try:
            future.result(timeout=15)
        except KafkaException as exc:
            from confluent_kafka import KafkaError

            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
        metadata = admin.list_topics(timeout=10)
    existing = metadata.topics.get(topic)
    if existing is None or existing.error is not None:
        raise ValueError("Topic metadata unavailable")
    if len(existing.partitions) != 1 or any(
        len(partition.replicas) != 1 for partition in existing.partitions.values()
    ):
        raise ValueError("Existing topic requires one partition and one replica")


def main():
    try:
        from confluent_kafka import KafkaException
        from confluent_kafka.admin import AdminClient
    except ImportError as exc:
        raise SystemExit("Install the streaming dependency group") from exc
    try:
        setup(AdminClient(kafka_settings()), topic_name())
    except (
        KafkaException,
        ValueError,
        TimeoutError,
        AttributeError,
        TypeError,
        KeyError,
    ) as exc:
        raise SystemExit(f"Topic setup failed: {exc}") from exc
    print("Topic ready")


if __name__ == "__main__":
    main()
