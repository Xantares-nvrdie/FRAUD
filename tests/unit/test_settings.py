import json
import logging
from pathlib import Path

import pytest
from pydantic import ValidationError

from fraud_detection.common.config import Settings, get_settings
from fraud_detection.common.logger import configure_logging

_REMOTE = "postgresql://user:demo_password@db.example.invalid/fraud"


def test_local_defaults() -> None:
    settings = Settings()
    assert "@127.0.0.1:55432/fraud_detection" in settings.database_url.get_secret_value()
    assert settings.migration_database_url is None
    assert settings.kafka_transaction_topic == "bank.transactions.v1"
    assert settings.spark_master == "local[2]"


def test_settings_read_dotenv_but_prioritize_shell(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    for field in Settings.model_fields:
        monkeypatch.delenv(field.upper(), raising=False)
    (tmp_path / ".env").write_text(
        f"DATABASE_URL={_REMOTE}?sslmode=verify-full&channel_binding=require\n"
        "MIGRATION_DATABASE_URL=\nLOG_LEVEL=WARNING\n"
    )
    monkeypatch.setenv("LOG_LEVEL", "DEBUG")
    get_settings.cache_clear()
    try:
        settings = get_settings()
        dsn = settings.database_url.get_secret_value()
        assert dsn.startswith("postgresql+psycopg://")
        assert "sslmode=verify-full" in dsn and "sslrootcert=system" in dsn
        assert "channel_binding=require" in dsn
        assert settings.migration_database_url is None
        assert settings.log_level == "DEBUG"
        assert "demo_password" not in repr(settings)
        assert "demo_password" not in settings.model_dump_json()
    finally:
        get_settings.cache_clear()


@pytest.mark.parametrize("field", ["database_url", "migration_database_url"])
@pytest.mark.parametrize(
    "dsn",
    [
        _REMOTE,
        f"{_REMOTE}?sslmode=require",
        f"{_REMOTE}?sslmode=disable",
        f"{_REMOTE}?sslmode=verify-full&sslmode=disable",
        "postgres://user:demo_password@localhost/db?host=remote",
        "postgres://user:demo_password@remote@localhost/db",
        "postgres://user:demo_password@localhost:xx/db",
        "mysql://user:demo_password@localhost/db",
    ],
)
def test_invalid_urls_are_rejected_and_redacted(field: str, dsn: str) -> None:
    with pytest.raises(ValidationError) as error:
        Settings.model_validate({field: dsn})
    assert "demo_password" not in str(error.value)


def test_logging_context_and_redaction(capsys: pytest.CaptureFixture[str]) -> None:
    logger = logging.getLogger("fraud_detection")
    handlers, level, propagate = logger.handlers[:], logger.level, logger.propagate
    try:
        settings = Settings(log_format="json")
        configure_logging(settings)
        configure_logging(settings)
        try:
            raise ValueError("demo_password")
        except ValueError:
            logger.exception("failed %s", _REMOTE, extra={"batch_id": 4, "password": "secret"})
        output = capsys.readouterr().err
        assert "demo_password" not in output and "secret" not in output
        record = json.loads(output)
        assert record["batch_id"] == 4
        assert record["error_type"] == "ValueError"
    finally:
        logger.handlers = handlers
        logger.setLevel(level)
        logger.propagate = propagate
