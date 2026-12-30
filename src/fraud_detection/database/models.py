"""SQLAlchemy Core metadata used by the ingestion pipeline and Alembic."""

from datetime import datetime

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

SCHEMAS = ("core", "fraud", "ml", "ops")
metadata = sa.MetaData()


def _now(name: str) -> sa.Column[datetime]:
    return sa.Column(name, sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now())


customers = sa.Table(
    "customers",
    metadata,
    sa.Column("customer_id", sa.Uuid, primary_key=True),
    sa.Column("customer_segment", sa.Text, nullable=False),
    sa.Column("home_city", sa.Text, nullable=False),
    _now("created_at"),
    schema="core",
)

accounts = sa.Table(
    "accounts",
    metadata,
    sa.Column("account_id", sa.Uuid, primary_key=True),
    sa.Column("customer_id", sa.ForeignKey("core.customers.customer_id"), nullable=False),
    sa.Column("account_type", sa.Text, nullable=False),
    sa.Column("currency", sa.CHAR(3), nullable=False),
    sa.Column("account_status", sa.Text, nullable=False),
    sa.Column("opened_at", sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("currency = 'IDR'", name="ck_account_currency"),
    sa.Index("ix_accounts_customer", "customer_id"),
    schema="core",
)

merchants = sa.Table(
    "merchants",
    metadata,
    sa.Column("merchant_id", sa.Uuid, primary_key=True),
    sa.Column("merchant_name", sa.Text, nullable=False),
    sa.Column("merchant_category", sa.Text, nullable=False),
    sa.Column("city", sa.Text),
    _now("created_at"),
    schema="core",
)

pipeline_batches = sa.Table(
    "pipeline_batches",
    metadata,
    sa.Column("batch_id", sa.Uuid, primary_key=True),
    sa.Column("query_id", sa.Uuid, nullable=False),
    sa.Column("spark_batch_id", sa.BigInteger, nullable=False),
    sa.Column("offset_ranges", JSONB, nullable=False),
    sa.Column("input_rows", sa.BigInteger, nullable=False),
    sa.Column("accepted_rows", sa.BigInteger, nullable=False),
    sa.Column("rejected_rows", sa.BigInteger, nullable=False),
    sa.Column("duration_ms", sa.BigInteger),
    sa.Column("status", sa.Text, nullable=False),
    _now("started_at"),
    sa.Column("finished_at", sa.DateTime(timezone=True)),
    sa.UniqueConstraint("query_id", "spark_batch_id", name="uq_pipeline_batch"),
    sa.CheckConstraint("spark_batch_id >= 0 AND duration_ms >= 0", name="ck_batch_metrics"),
    sa.CheckConstraint(
        "accepted_rows >= 0 AND rejected_rows >= 0 AND accepted_rows + rejected_rows <= input_rows",
        name="ck_batch_rows",
    ),
    sa.CheckConstraint("status IN ('RUNNING','SUCCEEDED','FAILED')", name="ck_batch_status"),
    schema="ops",
)

transactions = sa.Table(
    "transactions",
    metadata,
    sa.Column("transaction_id", sa.Uuid, primary_key=True),
    sa.Column("account_id", sa.ForeignKey("core.accounts.account_id"), nullable=False),
    sa.Column("merchant_id", sa.ForeignKey("core.merchants.merchant_id")),
    sa.Column("beneficiary_id", sa.Uuid),
    sa.Column("amount_minor", sa.BigInteger, nullable=False),
    sa.Column("currency", sa.CHAR(3), nullable=False),
    sa.Column("transaction_type", sa.Text, nullable=False),
    sa.Column("channel", sa.Text, nullable=False),
    sa.Column("device_id", sa.Uuid),
    sa.Column("city", sa.Text),
    sa.Column("event_time", sa.DateTime(timezone=True), nullable=False),
    sa.Column("ingested_at", sa.DateTime(timezone=True), nullable=False),
    _now("processed_at"),
    sa.Column("batch_id", sa.ForeignKey("ops.pipeline_batches.batch_id"), nullable=False),
    sa.Column("is_late", sa.Boolean, nullable=False, server_default=sa.false()),
    sa.Column("schema_version", sa.Integer, nullable=False),
    sa.Column("payload_hash", sa.Text, nullable=False),
    sa.CheckConstraint("currency = 'IDR'", name="ck_tx_currency"),
    sa.CheckConstraint("amount_minor > 0", name="ck_tx_amount"),
    sa.CheckConstraint("schema_version = 1", name="ck_tx_version"),
    sa.CheckConstraint(
        "channel IN ('MOBILE_BANKING','INTERNET_BANKING','ATM','POS','ECOMMERCE','QRIS')",
        name="ck_tx_channel",
    ),
    sa.CheckConstraint(
        "(transaction_type = 'TRANSFER' AND beneficiary_id IS NOT NULL) OR "
        "(transaction_type IN ('CARD_PAYMENT','ECOMMERCE','QR_PAYMENT') "
        "AND merchant_id IS NOT NULL) OR transaction_type = 'ATM_WITHDRAWAL'",
        name="ck_tx_type_target",
    ),
    schema="core",
)
sa.Index("ix_tx_account_time", transactions.c.account_id, transactions.c.event_time.desc())
sa.Index("ix_tx_time", transactions.c.event_time.desc())
sa.Index(
    "ix_tx_account_device_time",
    transactions.c.account_id,
    transactions.c.device_id,
    transactions.c.event_time,
)

rejected_events = sa.Table(
    "rejected_events",
    metadata,
    sa.Column("rejected_event_id", sa.Uuid, primary_key=True),
    sa.Column("batch_id", sa.ForeignKey("ops.pipeline_batches.batch_id"), nullable=False),
    sa.Column("topic", sa.Text, nullable=False),
    sa.Column("partition_id", sa.Integer, nullable=False),
    sa.Column("offset_id", sa.BigInteger, nullable=False),
    sa.Column("payload", sa.LargeBinary),
    sa.Column("reason", sa.Text, nullable=False),
    _now("rejected_at"),
    sa.UniqueConstraint("topic", "partition_id", "offset_id", name="uq_rejected_event_source"),
    sa.CheckConstraint("partition_id >= 0 AND offset_id >= 0", name="ck_rejected_source"),
    schema="ops",
)
