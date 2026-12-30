"""Offline database tests. No local or cloud service is required."""

import ssl
from io import StringIO
from pathlib import Path
from types import SimpleNamespace

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy.pool import NullPool, QueuePool

from fraud_detection.common.config import Settings
from fraud_detection.database.connection import make_engine, make_migration_engine
from fraud_detection.database.errors import database_hint
from fraud_detection.database.models import SCHEMAS, metadata

_ALEMBIC = Path(__file__).resolve().parents[2] / "alembic.ini"


def test_pool_and_direct_ddl_connection() -> None:
    settings = Settings(
        database_url=SecretStr("postgresql://app:dummy@pool.example/db?sslmode=verify-full"),
        migration_database_url=SecretStr(
            "postgres://ddl:dummy@direct.example/db?sslmode=verify-full"
        ),
    )
    app = make_engine(settings)
    ddl = make_migration_engine(settings)
    try:
        assert app.dialect.driver == "psycopg"
        assert app.url.host == "pool.example"
        assert ddl.url.host == "direct.example"
        assert ddl.url.query["sslmode"] == "verify-full"
        assert isinstance(app.pool, QueuePool)
        assert app.pool.size() == 3
        assert isinstance(ddl.pool, NullPool)
        assert "dummy" not in repr(app)
        assert "dummy" not in repr(ddl)
    finally:
        app.dispose()
        ddl.dispose()


def test_ddl_defaults_to_local_application_url() -> None:
    engine = make_migration_engine(Settings())
    try:
        assert engine.url.host == "127.0.0.1"
        assert engine.url.port == 55432
    finally:
        engine.dispose()


def test_offline_migration_covers_metadata() -> None:
    output = StringIO()
    command.upgrade(Config(str(_ALEMBIC), output_buffer=output), "head", sql=True)
    sql = output.getvalue()
    assert len(metadata.tables) == 6
    for schema in SCHEMAS:
        assert f"CREATE SCHEMA {schema}" in sql
    for table in metadata.sorted_tables:
        assert f"CREATE TABLE {table.fullname}" in sql
        for index in table.indexes:
            assert f"CREATE INDEX {index.name}" in sql
        for constraint in table.constraints:
            if isinstance(constraint, (sa.CheckConstraint, sa.UniqueConstraint)):
                assert f"CONSTRAINT {constraint.name}" in sql


def test_offline_downgrade_guards_against_data_loss() -> None:
    output = StringIO()
    command.downgrade(Config(str(_ALEMBIC), output_buffer=output), "head:base", sql=True)
    sql = output.getvalue()
    assert "CASCADE" not in sql
    assert "ACCESS EXCLUSIVE MODE NOWAIT" in sql
    for table in metadata.sorted_tables:
        assert sql.index(f"IF EXISTS (SELECT FROM {table.fullname})") < sql.index(
            f"DROP TABLE {table.fullname}"
        )


def test_python_ca_file_applies_to_both_endpoints(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SSL_CERT_FILE", raising=False)
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)
    monkeypatch.setattr(ssl, "get_default_verify_paths", lambda: SimpleNamespace(cafile="/ca.pem"))
    url = "postgresql://user:dummy@db.example/db?sslmode=verify-full&channel_binding=require"
    settings = Settings(
        database_url=SecretStr(url), migration_database_url=SecretStr(url + "&sslrootcert=system")
    )
    for factory in (make_engine, make_migration_engine):
        engine = factory(settings)
        try:
            _, params = engine.dialect.create_connect_args(engine.url)
            assert params["sslmode"] == "verify-full"
            assert params["sslrootcert"] == "/ca.pem"
            assert params["channel_binding"] == "require"
        finally:
            engine.dispose()


@pytest.mark.parametrize("override", ["SSL_CERT_FILE", "SSL_CERT_DIR", None])
def test_ca_overrides_are_preserved(monkeypatch: pytest.MonkeyPatch, override: str | None) -> None:
    monkeypatch.setattr(ssl, "get_default_verify_paths", lambda: SimpleNamespace(cafile="/ca.pem"))
    url = "postgresql://user:dummy@db.example/db?sslmode=verify-full"
    if override:
        monkeypatch.setenv(override, "/configured")
    else:
        url += "&sslrootcert=/private/ca.pem"
    engine = make_engine(Settings(database_url=SecretStr(url)))
    try:
        assert engine.url.query["sslrootcert"] == ("system" if override else "/private/ca.pem")
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("driver_message", "state", "expected"),
    [
        ("failed to resolve", None, "DNS"),
        ("certificate verify failed", None, "TLS"),
        ("password authentication failed", None, "Authentication"),
        ("permission denied", "42501", "SQLSTATE 42501"),
        ("duplicate schema", "42P06", "SQLSTATE 42P06"),
        ("opaque error", "invalid", "Database operation failed"),
    ],
)
def test_database_hint_never_prints_driver_input(
    driver_message: str, state: str | None, expected: str
) -> None:
    class DriverError(Exception):
        sqlstate = state

    original = DriverError(f"{driver_message} postgresql://owner:secret@host/db")
    error = sa.exc.OperationalError("secret statement", None, original)
    hint = database_hint(error)
    assert expected in hint
    assert "secret" not in hint and "owner" not in hint
