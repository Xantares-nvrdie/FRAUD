"""Rollback-only write tests on an explicitly selected disposable local database."""

import os
from collections.abc import Iterator
from datetime import UTC, datetime
from uuid import uuid4

import pytest
import sqlalchemy as sa
from pydantic import SecretStr

from fraud_detection.common.config import Settings
from fraud_detection.database import models
from fraud_detection.database.connection import make_engine
from fraud_detection.database.smoke import check_database

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def test_settings() -> Settings:
    raw = os.environ.get("TEST_DATABASE_URL")
    if not raw:
        pytest.skip("TEST_DATABASE_URL must point to a migrated local fraud_test database")
    settings = Settings(database_url=SecretStr(raw), app_env="testing")
    url = sa.make_url(settings.database_url.get_secret_value())
    if (
        url.host not in {"127.0.0.1", "localhost", "::1"}
        or url.port != 55432
        or not url.database
        or not (url.database == "fraud_test" or url.database.startswith("fraud_test_"))
    ):
        pytest.fail("Expected a dedicated local fraud_test database on port 55432")
    return settings


@pytest.fixture
def conn(test_settings: Settings) -> Iterator[sa.Connection]:
    engine = make_engine(test_settings)
    try:
        with engine.connect() as connection:
            with connection.begin() as transaction:
                try:
                    yield connection
                finally:
                    transaction.rollback()
    finally:
        engine.dispose()


def test_schema_ready(test_settings: Settings) -> None:
    check_database(test_settings)


def test_transaction_constraints_and_replay(conn: sa.Connection) -> None:
    now = datetime.now(UTC)
    customer, account, batch, tx_id = uuid4(), uuid4(), uuid4(), uuid4()
    conn.execute(
        models.customers.insert().values(
            customer_id=customer, customer_segment="RETAIL", home_city="Jakarta"
        )
    )
    conn.execute(
        models.accounts.insert().values(
            account_id=account,
            customer_id=customer,
            account_type="SAVINGS",
            currency="IDR",
            account_status="ACTIVE",
            opened_at=now,
        )
    )
    ledger = models.pipeline_batches.insert().values(
        batch_id=batch,
        query_id=uuid4(),
        spark_batch_id=0,
        offset_ranges={},
        input_rows=1,
        accepted_rows=1,
        rejected_rows=0,
        status="SUCCEEDED",
    )
    conn.execute(ledger)
    tx = models.transactions.insert().values(
        transaction_id=tx_id,
        account_id=account,
        amount_minor=35000,
        currency="IDR",
        transaction_type="TRANSFER",
        channel="MOBILE_BANKING",
        beneficiary_id=uuid4(),
        event_time=now,
        ingested_at=now,
        batch_id=batch,
        schema_version=1,
        payload_hash="test",
    )
    conn.execute(tx)
    for invalid in (
        tx,
        ledger.values(batch_id=uuid4()),
        tx.values(transaction_id=uuid4(), amount_minor=0),
        tx.values(transaction_id=uuid4(), beneficiary_id=None),
        tx.values(transaction_id=uuid4(), account_id=uuid4()),
    ):
        with pytest.raises(sa.exc.IntegrityError), conn.begin_nested():
            conn.execute(invalid)
    assert (
        conn.scalar(
            sa.select(models.transactions.c.amount_minor).where(
                models.transactions.c.transaction_id == tx_id
            )
        )
        == 35000
    )


def test_preserve_rejected_bytes_and_deduplicate(conn: sa.Connection) -> None:
    batch = uuid4()
    conn.execute(
        models.pipeline_batches.insert().values(
            batch_id=batch,
            query_id=uuid4(),
            spark_batch_id=1,
            offset_ranges={},
            input_rows=1,
            accepted_rows=0,
            rejected_rows=1,
            status="SUCCEEDED",
        )
    )
    payload = bytes([0, 255, 73])
    rejected = models.rejected_events.insert().values(
        rejected_event_id=uuid4(),
        batch_id=batch,
        topic=f"test-{uuid4()}",
        partition_id=1,
        offset_id=0,
        payload=payload,
        reason="Invalid UTF-8",
    )
    conn.execute(rejected)
    with pytest.raises(sa.exc.IntegrityError), conn.begin_nested():
        conn.execute(rejected.values(rejected_event_id=uuid4()))
    assert (
        conn.scalar(
            sa.select(models.rejected_events.c.payload).where(
                models.rejected_events.c.batch_id == batch
            )
        )
        == payload
    )
