"""Bounded, isolated Kafka and Spark probes for the local development cluster."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from uuid import uuid4

if TYPE_CHECKING:
    from fraud_detection.common.config import Settings

HEALTH_TOPIC = "bank.health.v1"
KAFKA_CONNECTOR = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.4"


@dataclass(frozen=True)
class Probe:
    offset: int
    payload: bytes


def _check_topics(topics: dict[str, Any], transaction_topic: str) -> None:
    if transaction_topic == HEALTH_TOPIC:
        raise ValueError("Use a separate transaction topic")
    for name, count in ((transaction_topic, 2), (HEALTH_TOPIC, 1)):
        topic = topics.get(name)
        if topic is None or topic.error or len(topic.partitions) != count:
            raise RuntimeError(f"Expected {name} with {count} partition(s). Run Kafka topic init.")
        for partition in topic.partitions.values():
            if partition.error or partition.leader < 0 or len(partition.replicas) != 1:
                raise RuntimeError(f"Expected an active leader and one replica for {name}")


def publish_probe(settings: Settings) -> Probe:
    """Check topic metadata, then record the exact offset acknowledged by Kafka."""
    from confluent_kafka import Producer

    producer = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "enable.idempotence": True,
            "message.timeout.ms": 10000,
        }
    )
    metadata = producer.list_topics(timeout=10)
    _check_topics(metadata.topics, settings.kafka_transaction_topic)
    payload = uuid4().hex.encode()
    delivered: list[Probe] = []

    def on_delivery(error: Any, message: Any) -> None:
        if error is not None:
            raise RuntimeError(f"Kafka delivery failed: {error}")
        delivered.append(Probe(message.offset(), payload))

    producer.produce(HEALTH_TOPIC, value=payload, partition=0, on_delivery=on_delivery)
    if producer.flush(12) or not delivered:
        raise TimeoutError("Kafka did not acknowledge the probe")
    return delivered[0]


def consume_probe(settings: Settings, probe: Probe) -> None:
    """Read the acknowledged probe without changing any application group offsets."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": f"health-{uuid4().hex}",
            "enable.auto.commit": False,
            "auto.offset.reset": "error",
        }
    )
    try:
        consumer.assign([TopicPartition(HEALTH_TOPIC, 0, probe.offset)])
        message = consumer.poll(10)
        if message is None:
            raise TimeoutError("Kafka probe read timed out")
        if message.error():
            raise RuntimeError(f"Kafka probe read failed: {message.error()}")
        if message.offset() != probe.offset or message.value() != probe.payload:
            raise RuntimeError("Kafka returned the wrong probe")
    finally:
        consumer.close()


def check_kafka(settings: Settings) -> None:
    consume_probe(settings, publish_probe(settings))


def _spark_offsets(offset: int) -> dict[str, str]:
    # Spark's endingOffsets is exclusive. Concurrent probes must not affect this read.
    return {
        "assign": json.dumps({HEALTH_TOPIC: [0]}),
        "startingOffsets": json.dumps({HEALTH_TOPIC: {"0": offset}}),
        "endingOffsets": json.dumps({HEALTH_TOPIC: {"0": offset + 1}}),
    }


def check_spark(settings: Settings) -> None:
    """Verify local DataFrame execution and a single bounded Kafka batch read."""
    from pyspark.sql import SparkSession

    probe = publish_probe(settings)
    consume_probe(settings, probe)
    spark = (
        SparkSession.builder.appName("fraud-smoke")
        .master(settings.spark_master)
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.jars.packages", KAFKA_CONNECTOR)
        .getOrCreate()
    )
    try:
        if spark.range(5).count() != 5:
            raise RuntimeError("Spark DataFrame check failed")
        records = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
            .options(**_spark_offsets(probe.offset))
            .load()
            .select("value")
            .collect()
        )
        if len(records) != 1 or records[0].value != probe.payload:
            raise RuntimeError("Spark returned the wrong Kafka probe")
    finally:
        spark.stop()
