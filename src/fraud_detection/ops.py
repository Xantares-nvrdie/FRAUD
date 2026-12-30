"""Phase 1 diagnostics and local-only test orchestration. Run from the repository root."""

import argparse
import logging
import os
import subprocess
import sys
from collections.abc import Callable
from statistics import median
from time import perf_counter

from alembic import command
from alembic.config import Config
from alembic.util import CommandError
from dotenv import dotenv_values
from pydantic import ValidationError
from sqlalchemy import URL, make_url
from sqlalchemy.exc import SQLAlchemyError

from fraud_detection.common.config import Settings, get_settings
from fraud_detection.common.logger import configure_logging
from fraud_detection.database.connection import make_engine
from fraud_detection.database.errors import MigrationError, database_hint
from fraud_detection.database.smoke import check_database
from fraud_detection.streaming.smoke import check_kafka, check_spark, consume_probe, publish_probe

LOG = logging.getLogger("fraud_detection.ops")


def select_local(*, test: bool) -> None:
    """Override both URLs before reading Settings, even if the shell points to Neon."""
    env = dotenv_values(".env", interpolate=False)
    password = os.getenv("LOCAL_POSTGRES_PASSWORD") or env.get("LOCAL_POSTGRES_PASSWORD")
    url = URL.create(
        "postgresql+psycopg",
        username="fraud_app",
        password=password or "local_dev_only",
        host="127.0.0.1",
        port=55432,
        database="fraud_test" if test else "fraud_detection",
    ).render_as_string(hide_password=False)
    os.environ.update(
        DATABASE_URL=url,
        MIGRATION_DATABASE_URL=url,
        KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:9092",
        APP_ENV="testing" if test else "development",
    )
    if test:
        os.environ["TEST_DATABASE_URL"] = url
    get_settings.cache_clear()


def check_target(settings: Settings, *, neon: bool) -> None:
    """Avoid applying DDL to an unrelated database or branch."""
    runtime = make_url(settings.database_url.get_secret_value())
    ddl = make_url((settings.migration_database_url or settings.database_url).get_secret_value())
    host = runtime.host or ""
    if neon:
        if not host.endswith(".neon.tech"):
            raise ValueError("Expected a Neon endpoint")
    elif host not in {"localhost", "127.0.0.1", "::1"} or runtime.port != 55432:
        raise ValueError("Expected local Compose PostgreSQL on port 55432")
    direct = host.replace("-pooler.", ".", 1)
    if (direct, runtime.database, runtime.port or 5432) != (
        ddl.host,
        ddl.database,
        ddl.port or 5432,
    ):
        raise ValueError("Migration URL must be the matching direct database URL")


def health(settings: Settings) -> int:
    checks: list[tuple[str, Callable[[Settings], None]]] = [
        ("PostgreSQL + Alembic", check_database),
        ("Kafka", check_kafka),
        ("Spark + Kafka", check_spark),
    ]
    failures = 0
    for name, check in checks:
        start = perf_counter()
        try:
            check(settings)
        except SQLAlchemyError as error:
            LOG.error("FAIL %s — %s", name, database_hint(error))
            failures += 1
        except Exception as error:
            # Driver messages may contain connection strings. Only log exception types.
            LOG.error("FAIL %s (%s)", name, type(error).__name__)
            failures += 1
        else:
            LOG.info("PASS %s (%.2f s)", name, perf_counter() - start)
    return int(failures > 0)


def benchmark(settings: Settings) -> None:
    engine = make_engine(settings)
    try:
        start = perf_counter()
        with engine.connect() as conn:
            connect_ms = (perf_counter() - start) * 1000
            samples = []
            for _ in range(20):
                start = perf_counter()
                conn.exec_driver_sql("SELECT 1").scalar_one()
                samples.append((perf_counter() - start) * 1000)
        print(
            f"Connect {connect_ms:.2f} ms | SELECT 1 (20 samples, same connection) "
            f"median {median(samples):.2f} ms | p95 {sorted(samples)[18]:.2f} ms"
        )
    finally:
        engine.dispose()


def persistence(settings: Settings) -> None:
    """Exercise both named volumes. Only used with the explicit local profile."""
    check_database(settings)
    probe = publish_probe(settings)
    subprocess.run(
        ["docker", "compose", "--profile", "local", "restart", "kafka", "postgres"],
        check=True,
        timeout=120,
    )
    subprocess.run(
        ["docker", "compose", "--profile", "local", "up", "-d", "--wait", "--wait-timeout", "180"],
        check=True,
        timeout=200,
    )
    consume_probe(settings, probe)
    check_database(settings)
    LOG.info("PASS Kafka offset and PostgreSQL schema after restart")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action", choices=("health", "benchmark", "migrate", "integration", "restart-test")
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--local", action="store_true")
    mode.add_argument("--neon", action="store_true")
    args = parser.parse_args()
    testing = args.action == "integration"
    if (testing or args.action == "restart-test") and not args.local:
        parser.error("This check requires --local")
    if args.local:
        select_local(test=testing)
    try:
        settings = get_settings()
    except ValidationError as exc:
        for issue in exc.errors(include_input=False, include_context=False, include_url=False):
            field = str(issue["loc"][0]).upper()
            print(f"FAIL {field} — {issue['msg']}", file=sys.stderr)
        return 1
    configure_logging(settings)
    if args.action == "migrate" or testing:
        check_target(settings, neon=args.neon)
        try:
            command.upgrade(Config("alembic.ini"), "head")
        except MigrationError as error:
            LOG.error("FAIL %s", error)
            return 1
        except CommandError:
            LOG.error(
                "FAIL Alembic — check alembic.ini and the database revision against migrations/versions."
            )
            return 1
        try:
            check_database(settings)
        except SQLAlchemyError as error:
            LOG.error("FAIL post-migration check via DATABASE_URL — %s", database_hint(error))
            return 1
        LOG.info("PASS migration and schema check")
        if testing:
            result = subprocess.call(
                [sys.executable, "-m", "pytest", "-m", "integration", "tests/integration"]
            )
            if result:
                return result
            # Only the empty, isolated test database can reach the downgrade.
            cfg = Config("alembic.ini")
            command.downgrade(cfg, "base")
            command.upgrade(cfg, "head")
            check_database(settings)
            LOG.info("PASS test database downgrade and upgrade")
    elif args.action == "health":
        return health(settings)
    elif args.action == "benchmark":
        benchmark(settings)
    elif args.action == "restart-test":
        persistence(settings)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        # Never print credential-bearing exceptions in a terminal or CI log.
        print(
            f"FAIL ({type(exc).__name__}). Check .env, service status and docs/database.md.",
            file=sys.stderr,
        )
        sys.exit(1)
