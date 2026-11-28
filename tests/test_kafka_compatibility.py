"""Compatibility entry points retain the existing publisher and topic contract."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from kafka_demo import producer, setup_topics
from spark.streaming_processor import TOPIC

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("value", [None, "isolated.activity"])
def test_runtime_topics(monkeypatch, value):
    from kafka_demo.config import DEFAULT_TOPIC, topic_name
    from spark.streaming_processor import start_query

    if value is None:
        monkeypatch.delenv("KAFKA_TOPIC", raising=False)
    else:
        monkeypatch.setenv("KAFKA_TOPIC", value)
    expected = value or DEFAULT_TOPIC
    assert topic_name() == expected
    session = Mock()
    reader = session.readStream.format.return_value
    reader.option.return_value = reader
    start_query(session, "broker:9092", Path("/tmp/unused"), Mock(), available_now=True)
    assert (("subscribe", expected), {}) in reader.option.call_args_list


@pytest.mark.parametrize("value", ["", "bad topic", "..", "a,b"])
def test_invalid_topic(monkeypatch, value):
    from kafka_demo.config import topic_name

    monkeypatch.setenv("KAFKA_TOPIC", value)
    with pytest.raises(ValueError):
        topic_name()


def test_producer_delegates(monkeypatch):
    publish = Mock(return_value=0)
    monkeypatch.setattr(producer, "kafka_main", publish)
    assert producer.main(["events.jsonl", "--max-events", "1"]) == 0
    publish.assert_called_once_with(["produce", "events.jsonl", "--max-events", "1"])


def metadata(partitions=1, replicas=1):
    topic = SimpleNamespace(
        error=None,
        partitions={
            i: SimpleNamespace(replicas=list(range(replicas)))
            for i in range(partitions)
        },
    )
    return SimpleNamespace(topics={TOPIC: topic})


def test_existing_topic_is_unchanged():
    pytest.importorskip("confluent_kafka")
    admin = Mock()
    admin.list_topics.return_value = metadata()
    setup_topics.setup(admin, TOPIC)
    admin.create_topics.assert_not_called()


def test_topic_creation():
    pytest.importorskip("confluent_kafka")
    admin = Mock()
    admin.list_topics.side_effect = [SimpleNamespace(topics={}), metadata()]
    admin.create_topics.return_value = {TOPIC: Mock()}
    setup_topics.setup(admin, TOPIC)
    admin.create_topics.assert_called_once()


@pytest.mark.parametrize("partitions,replicas", [(2, 1), (1, 2)])
def test_incompatible_topic_fails(partitions, replicas):
    pytest.importorskip("confluent_kafka")
    admin = Mock()
    admin.list_topics.return_value = metadata(partitions, replicas)
    with pytest.raises(ValueError, match="one partition"):
        setup_topics.setup(admin, TOPIC)


@pytest.mark.parametrize(
    "code",
    [
        "TOPIC_ALREADY_EXISTS",
        "TOPIC_AUTHORIZATION_FAILED",
        "_ALL_BROKERS_DOWN",
        "_TIMED_OUT",
    ],
)
def test_creation_errors(code):
    kafka = pytest.importorskip("confluent_kafka")
    admin = Mock()
    admin.list_topics.side_effect = [SimpleNamespace(topics={}), metadata()]
    future = Mock()
    future.result.side_effect = kafka.KafkaException(
        kafka.KafkaError(getattr(kafka.KafkaError, code))
    )
    admin.create_topics.return_value = {TOPIC: future}
    if code == "TOPIC_ALREADY_EXISTS":
        setup_topics.setup(admin, TOPIC)
        assert admin.list_topics.call_count == 2
    else:
        with pytest.raises(kafka.KafkaException):
            setup_topics.setup(admin, TOPIC)


@pytest.mark.parametrize(
    "result",
    [
        None,
        SimpleNamespace(topics={TOPIC: None}),
        SimpleNamespace(topics={TOPIC: SimpleNamespace(error="unavailable")}),
    ],
)
def test_bad_metadata_cli(monkeypatch, capsys, result):
    pytest.importorskip("confluent_kafka")
    import confluent_kafka.admin as api

    admin = Mock()
    admin.list_topics.return_value = result
    monkeypatch.setattr(api, "AdminClient", Mock(return_value=admin))
    with pytest.raises(SystemExit, match="Topic setup failed"):
        setup_topics.main()
    assert "Topic ready" not in capsys.readouterr().out


@pytest.mark.parametrize("error", [TimeoutError("timeout"), ValueError("unavailable")])
def test_failure_cli(monkeypatch, capsys, error):
    pytest.importorskip("confluent_kafka")
    import confluent_kafka.admin as api

    admin = Mock()
    admin.list_topics.side_effect = error
    monkeypatch.setattr(api, "AdminClient", Mock(return_value=admin))
    with pytest.raises(SystemExit, match="Topic setup failed"):
        setup_topics.main()
    assert "Topic ready" not in capsys.readouterr().out


@pytest.mark.parametrize("value", [None, "isolated.activity"])
def test_publisher_selected_topic(monkeypatch, tmp_path, value):
    kafka = pytest.importorskip("confluent_kafka")
    from kafka_demo import __main__ as cli

    if value is None:
        monkeypatch.delenv("KAFKA_TOPIC", raising=False)
    else:
        monkeypatch.setenv("KAFKA_TOPIC", value)
    path = tmp_path / "event.jsonl"
    path.write_text("")
    client = Mock()
    monkeypatch.setattr(kafka, "Producer", Mock(return_value=client))
    publish = Mock(return_value=1)
    monkeypatch.setattr(cli, "publish", publish)
    assert producer.main([str(path), "--max-events", "1"]) == 0
    assert publish.call_args.args[1] == (value or TOPIC)


@pytest.mark.parametrize("value", [None, "isolated.activity"])
def test_initializer_selected_topic(monkeypatch, value):
    pytest.importorskip("confluent_kafka")
    import confluent_kafka.admin as api

    if value is None:
        monkeypatch.delenv("KAFKA_TOPIC", raising=False)
    else:
        monkeypatch.setenv("KAFKA_TOPIC", value)
    monkeypatch.setattr(api, "AdminClient", Mock())
    setup = Mock()
    monkeypatch.setattr(setup_topics, "setup", setup)
    setup_topics.main()
    assert setup.call_args.args[1] == (value or TOPIC)
