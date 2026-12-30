"""Process-level configuration shared by CLI checks, migrations and applications."""

from functools import lru_cache
from os import environ
from pathlib import Path
from typing import Literal
from urllib.parse import parse_qsl, urlencode, urlsplit

from dotenv import dotenv_values
from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator

_LOCAL_URL = "postgresql+psycopg://fraud_app:local_dev_only@127.0.0.1:55432/fraud_detection"
_LOCAL_HOSTS = {"127.0.0.1", "localhost", "::1"}
_DB_OPTIONS = {"sslmode", "sslrootcert", "channel_binding", "connect_timeout", "application_name"}


def _postgres_url(value: SecretStr) -> SecretStr:
    """Fail closed for remote hosts. Only accept options that cannot redirect the connection."""
    raw = value.get_secret_value()
    try:
        parsed = urlsplit(raw)
        options = parse_qsl(parsed.query, keep_blank_values=True, strict_parsing=True)
        port = parsed.port
    except ValueError:
        raise ValueError("malformed PostgreSQL URL") from None
    if (
        parsed.scheme not in {"postgres", "postgresql", "postgresql+psycopg"}
        or not parsed.hostname
        or not parsed.username
        or not parsed.path.strip("/")
        or parsed.netloc.count("@") != 1
        or parsed.fragment
        or any(c.isspace() for c in raw)
        or port == 0
    ):
        raise ValueError("expected a PostgreSQL URL with user, host and database")
    params = dict(options)
    if len(options) != len(params) or not params.keys() <= _DB_OPTIONS:
        raise ValueError("unsupported or duplicate PostgreSQL connection option")
    if parsed.hostname not in _LOCAL_HOSTS:
        if params.get("sslmode") != "verify-full":
            raise ValueError("remote PostgreSQL requires sslmode=verify-full")
        if not params.get("sslrootcert"):
            params["sslrootcert"] = "system"
    return SecretStr(parsed._replace(scheme="postgresql+psycopg", query=urlencode(params)).geturl())


class Settings(BaseModel):
    """Validated deployment settings. Call get_settings() to read the environment."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", hide_input_in_errors=True, validate_default=True
    )
    database_url: SecretStr = SecretStr(_LOCAL_URL)
    migration_database_url: SecretStr | None = None
    kafka_bootstrap_servers: str = Field("127.0.0.1:9092", min_length=1)
    kafka_transaction_topic: str = Field(
        "bank.transactions.v1", pattern=r"^[A-Za-z0-9_.-]+$", max_length=249
    )
    spark_master: str = Field("local[2]", pattern=r"^local(\[([1-9][0-9]*|\*)\])?$")
    spark_driver_memory: str = Field("1g", pattern=r"^[1-9][0-9]*[mMgG]$")
    spark_checkpoint_dir: Path = Path("checkpoints")
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    log_format: Literal["text", "json"] = "text"
    app_env: Literal["development", "testing", "demo", "production"] = "development"

    @field_validator("migration_database_url", mode="before")
    @classmethod
    def _optional_migration_url(cls, value: object) -> object:
        return None if value == "" else value

    @field_validator("database_url", "migration_database_url")
    @classmethod
    def _validate_url(cls, value: SecretStr | None) -> SecretStr | None:
        return _postgres_url(value) if value is not None else None


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Read uppercase environment variables, falling back to the project's .env file."""
    source = {**dotenv_values(".env", interpolate=False), **environ}
    return Settings.model_validate(
        {key: source[key.upper()] for key in Settings.model_fields if key.upper() in source}
    )
