"""Shared database access for Neon and the local Compose profile."""

from sqlalchemy import Engine, create_engine
from sqlalchemy.pool import NullPool

from fraud_detection.common.config import Settings


def make_engine(settings: Settings) -> Engine:
    """Build one bounded connection pool per application process."""
    return create_engine(
        settings.database_url.get_secret_value(),
        pool_size=3,
        max_overflow=1,
        pool_timeout=5,
        pool_pre_ping=True,
        hide_parameters=True,
        connect_args={"connect_timeout": 8, "application_name": "fraud-detection"},
    )


def make_migration_engine(settings: Settings) -> Engine:
    """Use the direct endpoint for DDL, without a second persistent pool."""
    url = settings.migration_database_url or settings.database_url
    return create_engine(
        url.get_secret_value(),
        poolclass=NullPool,
        hide_parameters=True,
        connect_args={"connect_timeout": 8, "application_name": "fraud-migrations"},
    )
