"""Actionable database diagnostics without exposing raw driver messages."""

import re

from alembic.util import CommandError
from sqlalchemy.exc import SQLAlchemyError


class MigrationError(CommandError):
    """An Alembic error containing only a fixed stage and sanitized diagnosis."""


_SQLSTATE_HINTS = {
    "28P01": "Authentication failed. Check the role and password in the connection URL.",
    "28000": "Authorization failed. Check the role and endpoint access rules.",
    "3D000": "Database not found. Check the database name on this branch.",
    "42501": "Insufficient privileges. Check the role grants in docs/database.md.",
    "42P06": "Schema already exists. Check the target branch and Alembic history.",
    "42P07": "Table already exists. Check the target branch and Alembic history.",
    "42P01": "Missing table. Check the database and migration revision.",
    "53300": "Connection limit reached. Check active sessions.",
    "25006": "Read-only connection. Use a writable endpoint for migrations.",
}


def database_hint(error: SQLAlchemyError) -> str:
    """Inspect locally, exposing only SQLSTATE and a fixed message."""
    original = getattr(error, "orig", None)
    state = getattr(original, "sqlstate", None)
    if isinstance(state, str) and re.fullmatch(r"[0-9A-Z]{5}", state):
        hint = _SQLSTATE_HINTS.get(state, "Check PostgreSQL logs and migration history.")
        return f"SQLSTATE {state} — {hint}"

    message = str(original).lower()
    if any(
        key in message
        for key in (
            "failed to resolve",
            "could not translate",
            "nodename nor servname",
            "name or service not known",
        )
    ):
        return "DNS lookup failed. Check the endpoint hostname and network."
    if "certificate" in message or "sslrootcert" in message:
        return "TLS certificate check failed. Check the hostname and sslrootcert CA file."
    if "channel binding" in message:
        return "Channel binding failed. Check the endpoint and driver TLS settings."
    if "authentication failed" in message or "no password supplied" in message:
        return "Authentication failed. Check the role and password in the connection URL."
    if "timeout" in message or "timed out" in message:
        return "Connection timed out. Check the network and endpoint status."
    if "connection refused" in message:
        return "Connection refused. Check the database service and port."
    return "Database operation failed. Check PostgreSQL logs and docs/database.md."
