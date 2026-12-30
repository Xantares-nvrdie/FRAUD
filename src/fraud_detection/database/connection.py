"""Shared database access for Neon and the local Compose profile."""

import os
import ssl

from pydantic import SecretStr
from sqlalchemy import URL, Engine, create_engine, make_url
from sqlalchemy.pool import NullPool

from fraud_detection.common.config import Settings


def _connection_url(value: SecretStr) -> URL:
    url = make_url(value.get_secret_value())
    # psycopg-binary can ship OpenSSL with CA paths absent on the host.
    # Preserve explicit certificate paths and OpenSSL environment overrides.
    if (
        url.query.get("sslmode") == "verify-full"
        and url.query.get("sslrootcert") == "system"
        and "SSL_CERT_FILE" not in os.environ
        and "SSL_CERT_DIR" not in os.environ
    ):
        cafile = ssl.get_default_verify_paths().cafile
        if cafile:
            return url.update_query_dict({"sslrootcert": cafile})
    return url


def make_engine(settings: Settings) -> Engine:
    """Build one bounded connection pool per application process."""
    return create_engine(
        _connection_url(settings.database_url),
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
        _connection_url(url),
        poolclass=NullPool,
        hide_parameters=True,
        connect_args={"connect_timeout": 8, "application_name": "fraud-migrations"},
    )
