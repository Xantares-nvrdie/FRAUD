"""Run after Kafka topic initialization. Spark requires a local JDK and Maven access."""

import pytest

from fraud_detection.common.config import get_settings
from fraud_detection.streaming.smoke import check_kafka, check_spark

pytestmark = pytest.mark.integration


def test_kafka_round_trip() -> None:
    check_kafka(get_settings())


def test_spark_kafka_batch_read() -> None:
    check_spark(get_settings())
