"""Alembic environment for the four owned PostgreSQL schemas."""

from alembic import context
from alembic.util import CommandError
from sqlalchemy.exc import SQLAlchemyError

from fraud_detection.common.config import get_settings
from fraud_detection.database.connection import make_migration_engine
from fraud_detection.database.models import SCHEMAS, metadata


def include_name(name: str | None, type_: str, parent_names: object) -> bool:
    # Ignore the default public schema and unrelated provider-managed schemas.
    return type_ != "schema" or name in SCHEMAS


def online() -> None:
    engine = make_migration_engine(get_settings())
    try:
        with engine.connect() as conn:
            context.configure(
                connection=conn,
                target_metadata=metadata,
                include_schemas=True,
                include_name=include_name,
                version_table_schema="public",
            )
            with context.begin_transaction():
                context.run_migrations()
    except SQLAlchemyError as error:
        # Avoid leaking credentials, connection details or SQL arguments to CI.
        state = getattr(getattr(error, "orig", None), "sqlstate", None)
        raise CommandError(
            f"Migration failed ({type(error).__name__}, SQLSTATE {state or 'unknown'}). "
            "Check the database endpoint, privileges, existing schema and data."
        ) from None
    finally:
        engine.dispose()


if context.is_offline_mode():
    context.configure(
        dialect_name="postgresql",
        target_metadata=metadata,
        literal_binds=True,
        version_table_schema="public",
    )
    with context.begin_transaction():
        context.run_migrations()
else:
    online()
