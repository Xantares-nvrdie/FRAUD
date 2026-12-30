"""Verify the deployed migration and application schema without writing data."""

from pathlib import Path

import sqlalchemy as sa
from alembic.script import ScriptDirectory

from fraud_detection.common.config import Settings
from fraud_detection.database.connection import make_engine
from fraud_detection.database.models import SCHEMAS, metadata

_MIGRATIONS = Path(__file__).resolve().parents[3] / "migrations"


def check_database(settings: Settings) -> None:
    expected_heads = set(ScriptDirectory(str(_MIGRATIONS)).get_heads())
    engine = make_engine(settings)
    try:
        with engine.connect() as conn:
            conn.exec_driver_sql("SET TRANSACTION READ ONLY")
            heads = set(conn.scalars(sa.text("SELECT version_num FROM public.alembic_version")))
            if heads != expected_heads:
                raise RuntimeError("Database revision mismatch. Run Alembic upgrade head.")

            inspector = sa.inspect(conn)
            missing_schemas = set(SCHEMAS).difference(inspector.get_schema_names())
            if missing_schemas:
                raise RuntimeError(f"Missing schemas: {sorted(missing_schemas)}")

            # Bound network trips by querying each schema as a group.
            for schema in SCHEMAS:
                tables = [table for table in metadata.tables.values() if table.schema == schema]
                if not tables:
                    continue
                columns = inspector.get_multi_columns(schema=schema)
                indexes = inspector.get_multi_indexes(schema=schema)
                for table in tables:
                    key = (schema, table.name)
                    deployed = {column["name"] for column in columns.get(key, [])}
                    if not set(table.columns.keys()) <= deployed:
                        raise RuntimeError(f"Missing table or columns in {table.fullname}")
                    deployed_indexes = {index["name"] for index in indexes.get(key, [])}
                    if any(index.name not in deployed_indexes for index in table.indexes):
                        raise RuntimeError(f"Missing indexes on {table.fullname}")
    finally:
        engine.dispose()
