"""Test metadata and offset invariants without Docker, Kafka or a JVM."""

import json
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from fraud_detection.common.config import Settings
from fraud_detection.streaming.smoke import (
    HEALTH_TOPIC,
    Probe,
    _check_topics,
    _spark_offsets,
    consume_probe,
)

TRANSACTIONS = "bank.transactions.v1"


def topic(partitions: int) -> SimpleNamespace:
    return SimpleNamespace(
        error=None,
        partitions={
            n: SimpleNamespace(error=None, leader=1, replicas=[1]) for n in range(partitions)
        },
    )


def test_valid_topic_metadata() -> None:
    _check_topics({HEALTH_TOPIC: topic(1), TRANSACTIONS: topic(2)}, TRANSACTIONS)


def test_rejects_non_isolated_probe() -> None:
    with pytest.raises(ValueError, match="separate"):
        _check_topics({HEALTH_TOPIC: topic(1)}, HEALTH_TOPIC)


def test_requires_transaction_partition_count() -> None:
    for topics in ({HEALTH_TOPIC: topic(1)}, {HEALTH_TOPIC: topic(1), TRANSACTIONS: topic(1)}):
        with pytest.raises(RuntimeError, match="2 partition"):
            _check_topics(topics, TRANSACTIONS)


def test_rejects_unavailable_partition() -> None:
    transactions = topic(2)
    transactions.partitions[0].leader = -1
    with pytest.raises(RuntimeError, match="leader"):
        _check_topics({HEALTH_TOPIC: topic(1), TRANSACTIONS: transactions}, TRANSACTIONS)


@pytest.mark.parametrize("offset", [0, 412])
def test_spark_reads_one_record_only(offset: int) -> None:
    options = _spark_offsets(offset)
    assert json.loads(options["assign"]) == {HEALTH_TOPIC: [0]}
    assert json.loads(options["startingOffsets"]) == {HEALTH_TOPIC: {"0": offset}}
    assert json.loads(options["endingOffsets"]) == {HEALTH_TOPIC: {"0": offset + 1}}


@pytest.mark.parametrize("timeout", [False, True])
def test_failed_read_closes_consumer(monkeypatch: pytest.MonkeyPatch, timeout: bool) -> None:
    kafka = Mock()
    monkeypatch.setitem(sys.modules, "confluent_kafka", kafka)
    consumer = kafka.Consumer.return_value
    message = Mock()
    message.error.return_value = None
    message.offset.return_value = 10
    message.value.return_value = b"unrelated"
    consumer.poll.return_value = None if timeout else message

    with pytest.raises(TimeoutError if timeout else RuntimeError):
        consume_probe(Settings(), Probe(10, b"expected"))

    kafka.TopicPartition.assert_called_once_with(HEALTH_TOPIC, 0, 10)
    assert not kafka.Consumer.call_args.args[0]["enable.auto.commit"]
    consumer.close.assert_called_once_with()
