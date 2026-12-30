"""Create the ingestion schema and reserve namespaces for ML and fraud."""

from alembic import op

revision = "0001_foundation"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Intentionally fail if a schema already exists. Never take ownership of it.
    for schema in ("core", "fraud", "ml", "ops"):
        op.execute(f"CREATE SCHEMA {schema}")

    op.execute("""
        CREATE TABLE core.customers (
            customer_id uuid PRIMARY KEY,
            customer_segment text NOT NULL,
            home_city text NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now()
        )
    """)
    op.execute("""
        CREATE TABLE core.accounts (
            account_id uuid PRIMARY KEY,
            customer_id uuid NOT NULL REFERENCES core.customers (customer_id),
            account_type text NOT NULL,
            currency char(3) NOT NULL,
            account_status text NOT NULL,
            opened_at timestamptz NOT NULL,
            CONSTRAINT ck_account_currency CHECK (currency = 'IDR')
        )
    """)
    op.execute("CREATE INDEX ix_accounts_customer ON core.accounts (customer_id)")
    op.execute("""
        CREATE TABLE core.merchants (
            merchant_id uuid PRIMARY KEY,
            merchant_name text NOT NULL,
            merchant_category text NOT NULL,
            city text,
            created_at timestamptz NOT NULL DEFAULT now()
        )
    """)
    op.execute("""
        CREATE TABLE ops.pipeline_batches (
            batch_id uuid PRIMARY KEY,
            query_id uuid NOT NULL,
            spark_batch_id bigint NOT NULL,
            offset_ranges jsonb NOT NULL,
            input_rows bigint NOT NULL,
            accepted_rows bigint NOT NULL,
            rejected_rows bigint NOT NULL,
            duration_ms bigint,
            status text NOT NULL,
            started_at timestamptz NOT NULL DEFAULT now(),
            finished_at timestamptz,
            CONSTRAINT uq_pipeline_batch UNIQUE (query_id, spark_batch_id),
            CONSTRAINT ck_batch_metrics CHECK (spark_batch_id >= 0 AND duration_ms >= 0),
            CONSTRAINT ck_batch_rows CHECK (
                accepted_rows >= 0 AND rejected_rows >= 0
                AND accepted_rows + rejected_rows <= input_rows
            ),
            CONSTRAINT ck_batch_status CHECK (status IN ('RUNNING','SUCCEEDED','FAILED'))
        )
    """)
    op.execute("""
        CREATE TABLE core.transactions (
            transaction_id uuid PRIMARY KEY,
            account_id uuid NOT NULL REFERENCES core.accounts (account_id),
            merchant_id uuid REFERENCES core.merchants (merchant_id),
            beneficiary_id uuid,
            amount_minor bigint NOT NULL,
            currency char(3) NOT NULL,
            transaction_type text NOT NULL,
            channel text NOT NULL,
            device_id uuid,
            city text,
            event_time timestamptz NOT NULL,
            ingested_at timestamptz NOT NULL,
            processed_at timestamptz NOT NULL DEFAULT now(),
            batch_id uuid NOT NULL REFERENCES ops.pipeline_batches (batch_id),
            is_late boolean NOT NULL DEFAULT false,
            schema_version integer NOT NULL,
            payload_hash text NOT NULL,
            CONSTRAINT ck_tx_currency CHECK (currency = 'IDR'),
            CONSTRAINT ck_tx_amount CHECK (amount_minor > 0),
            CONSTRAINT ck_tx_version CHECK (schema_version = 1),
            CONSTRAINT ck_tx_channel CHECK (
                channel IN ('MOBILE_BANKING','INTERNET_BANKING','ATM','POS','ECOMMERCE','QRIS')
            ),
            CONSTRAINT ck_tx_type_target CHECK (
                (transaction_type = 'TRANSFER' AND beneficiary_id IS NOT NULL) OR
                (transaction_type IN ('CARD_PAYMENT','ECOMMERCE','QR_PAYMENT')
                    AND merchant_id IS NOT NULL) OR transaction_type = 'ATM_WITHDRAWAL'
            )
        )
    """)
    op.execute("CREATE INDEX ix_tx_account_time ON core.transactions (account_id, event_time DESC)")
    op.execute("CREATE INDEX ix_tx_time ON core.transactions (event_time DESC)")
    op.execute(
        "CREATE INDEX ix_tx_account_device_time "
        "ON core.transactions (account_id, device_id, event_time)"
    )
    op.execute("""
        CREATE TABLE ops.rejected_events (
            rejected_event_id uuid PRIMARY KEY,
            batch_id uuid NOT NULL REFERENCES ops.pipeline_batches (batch_id),
            topic text NOT NULL,
            partition_id integer NOT NULL,
            offset_id bigint NOT NULL,
            payload bytea,
            reason text NOT NULL,
            rejected_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT uq_rejected_event_source UNIQUE (topic, partition_id, offset_id),
            CONSTRAINT ck_rejected_source CHECK (partition_id >= 0 AND offset_id >= 0)
        )
    """)


def downgrade() -> None:
    # Lock until commit so a concurrent insert cannot race the empty-table guard.
    tables = (
        "ops.rejected_events",
        "core.transactions",
        "ops.pipeline_batches",
        "core.merchants",
        "core.accounts",
        "core.customers",
    )
    op.execute(f"LOCK TABLE {', '.join(tables)} IN ACCESS EXCLUSIVE MODE NOWAIT")
    for table in tables:
        op.execute(f"""
            DO $$
            BEGIN
                IF EXISTS (SELECT FROM {table}) THEN
                    RAISE EXCEPTION 'Refusing to drop nonempty table {table}';
                END IF;
            END;
            $$
        """)
        op.execute(f"DROP TABLE {table}")
    for schema in ("ops", "ml", "fraud", "core"):
        op.execute(f"DROP SCHEMA {schema} RESTRICT")
