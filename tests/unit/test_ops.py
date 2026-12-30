import logging
import os
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest
from pydantic import SecretStr
from sqlalchemy import make_url
from sqlalchemy.exc import OperationalError

from fraud_detection import ops
from fraud_detection.common.config import Settings, get_settings

DIRECT = "postgresql://owner:secret@ep-demo.region.aws.neon.tech/fraud?sslmode=verify-full"
POOLED = DIRECT.replace("ep-demo.", "ep-demo-pooler.")


def test_neon_ssl_error_names_both_fields_without_credentials(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys, "argv", ["ops", "migrate", "--neon"])
    monkeypatch.setenv("DATABASE_URL", POOLED.replace("verify-full", "require"))
    monkeypatch.setenv("MIGRATION_DATABASE_URL", DIRECT.replace("verify-full", "require"))
    get_settings.cache_clear()
    try:
        assert ops.main() == 1
        output = capsys.readouterr().err
        assert "FAIL DATABASE_URL" in output and "FAIL MIGRATION_DATABASE_URL" in output
        assert "sslmode=verify-full" in output
        assert "secret" not in output and "ep-demo" not in output
    finally:
        get_settings.cache_clear()


def test_migrate_accepts_matching_neon_pair() -> None:
    settings = Settings(database_url=SecretStr(POOLED), migration_database_url=SecretStr(DIRECT))
    ops.check_target(settings, neon=True)


@pytest.mark.parametrize(
    "ddl",
    [
        POOLED,
        DIRECT.replace("ep-demo", "ep-other"),
        DIRECT.replace("/fraud?", "/other?"),
        DIRECT.replace(".tech/", ".tech:5433/"),
        None,
    ],
)
def test_rejects_unrelated_migration_target(ddl: str | None) -> None:
    settings = Settings(
        database_url=SecretStr(POOLED), migration_database_url=SecretStr(ddl) if ddl else None
    )
    with pytest.raises(ValueError, match="matching"):
        ops.check_target(settings, neon=True)


def test_local_and_neon_cannot_be_swapped() -> None:
    with pytest.raises(ValueError):
        ops.check_target(Settings(), neon=True)
    with pytest.raises(ValueError):
        ops.check_target(Settings(database_url=SecretStr(DIRECT)), neon=False)


def test_integration_overrides_both_urls_and_kafka(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DATABASE_URL", POOLED)
    monkeypatch.setenv("MIGRATION_DATABASE_URL", DIRECT)
    monkeypatch.setenv("TEST_DATABASE_URL", DIRECT)
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "external.invalid:9092")
    monkeypatch.setenv("APP_ENV", "demo")
    monkeypatch.setenv("LOCAL_POSTGRES_PASSWORD", "abc@#:")
    get_settings.cache_clear()
    try:
        assert get_settings().app_env == "demo"
        ops.select_local(test=True)
        settings = get_settings()
        assert settings.app_env == "testing"
        assert settings.database_url == settings.migration_database_url
        assert settings.database_url.get_secret_value() == os.environ["TEST_DATABASE_URL"]
        url = make_url(settings.database_url.get_secret_value())
        assert url.database == "fraud_test" and url.host == "127.0.0.1" and url.port == 55432
        assert url.password == "abc@#:"
        assert settings.kafka_bootstrap_servers == "127.0.0.1:9092"
    finally:
        get_settings.cache_clear()


@pytest.mark.parametrize("action", ["restart-test", "integration"])
def test_reject_implicit_service_changes(action: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "argv", ["ops", action])
    with pytest.raises(SystemExit) as error:
        ops.main()
    assert error.value.code == 2


def test_health_continues_after_failure(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(ops, "LOG", logging.getLogger("test.ops"))
    kafka, spark = Mock(), Mock()
    monkeypatch.setattr(ops, "check_database", Mock(side_effect=RuntimeError(POOLED)))
    monkeypatch.setattr(ops, "check_kafka", kafka)
    monkeypatch.setattr(ops, "check_spark", spark)
    assert ops.health(Settings()) == 1
    kafka.assert_called_once()
    spark.assert_called_once()
    assert "FAIL PostgreSQL" in caplog.text and "secret" not in caplog.text


@pytest.mark.parametrize("exit_code", [0, 1])
def test_downgrade_only_after_successful_local_tests(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, exit_code: int
) -> None:
    monkeypatch.chdir(tmp_path)
    for key in ("DATABASE_URL", "MIGRATION_DATABASE_URL", "TEST_DATABASE_URL"):
        monkeypatch.setenv(key, DIRECT)
    monkeypatch.setenv("APP_ENV", "demo")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "external.invalid:9092")
    monkeypatch.setattr(sys, "argv", ["ops", "integration", "--local"])
    monkeypatch.setattr(ops, "configure_logging", Mock())
    monkeypatch.setattr(ops, "check_database", Mock())
    monkeypatch.setattr(ops.subprocess, "call", Mock(return_value=exit_code))
    commands = Mock()
    monkeypatch.setattr(ops, "command", commands)
    try:
        assert ops.main() == exit_code
        assert make_url(os.environ["MIGRATION_DATABASE_URL"]).database == "fraud_test"
        assert commands.upgrade.call_count == (1 if exit_code else 2)
        assert commands.downgrade.call_count == (0 if exit_code else 1)
    finally:
        get_settings.cache_clear()


def test_restart_checks_both_sides_of_restart(monkeypatch: pytest.MonkeyPatch) -> None:
    events = Mock()
    for name in ("check_database", "publish_probe", "consume_probe"):
        monkeypatch.setattr(ops, name, getattr(events, name))
    monkeypatch.setattr(ops.subprocess, "run", events.run)
    settings = Settings()
    ops.persistence(settings)
    assert [call[0] for call in events.mock_calls] == [
        "check_database",
        "publish_probe",
        "run",
        "run",
        "consume_probe",
        "check_database",
    ]
    events.consume_probe.assert_called_once_with(settings, events.publish_probe.return_value)
    assert "restart" in events.run.call_args_list[0].args[0]
    assert "--wait" in events.run.call_args_list[1].args[0]


def test_neon_migration_reports_connection_stage_without_secrets(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    settings = Settings(database_url=SecretStr(POOLED), migration_database_url=SecretStr(DIRECT))
    monkeypatch.setattr(sys, "argv", ["ops", "migrate", "--neon"])
    monkeypatch.setattr(ops, "configure_logging", Mock())
    monkeypatch.setattr(ops, "get_settings", lambda: settings)
    monkeypatch.setattr(ops, "LOG", logging.getLogger("test.ops"))
    monkeypatch.setattr("fraud_detection.common.config.get_settings", lambda: settings)
    engine = Mock()
    engine.connect.side_effect = OperationalError(
        None, None, Exception("certificate verify failed " + DIRECT)
    )
    monkeypatch.setattr(
        "fraud_detection.database.connection.make_migration_engine", lambda _: engine
    )
    assert ops.main() == 1
    assert "PostgreSQL migration connection" in caplog.text
    assert "TLS" in caplog.text
    assert "secret" not in caplog.text and "ep-demo" not in caplog.text
    engine.dispose.assert_called_once()
