"""Connections to PostgreSQL, with a limit on how long each step can take.

The limits must keep one failed attempt well below the age at which the liveness
probe restarts the consumer. ADR 003 has the calculation.
"""

from typing import Any

import psycopg
from psycopg import errors

from telemetry_pipeline.settings import (
    POSTGRES_DATABASE,
    POSTGRES_PORT,
    DatabaseSettings,
    SettingsError,
)

type Connection = psycopg.Connection[tuple[Any, ...]]

SCHEMA = "telemetry"

CONNECT_TIMEOUT_SECONDS = 5
STATEMENT_TIMEOUT_SECONDS = 10
# If a node disappears during a transaction, its key locks would otherwise block
# other consumers until the server notices, which can take hours.
IDLE_IN_TRANSACTION_SECONDS = 15
# The server enforces the statement timeout, so it does not help when the network is
# gone. These make the client's own operating system give up instead.
DEAD_NETWORK_SECONDS = 20

# Errors that can disappear by themselves. The last two are not OperationalErrors in
# psycopg: a server that is read-only during a failover, and a session that was closed
# because this process was stalled. All other errors are bugs or missing permissions.
RETRYABLE_ERRORS = (
    psycopg.OperationalError,
    errors.ReadOnlySqlTransaction,
    errors.IdleInTransactionSessionTimeout,
)


def read_password(settings: DatabaseSettings) -> str:
    try:
        password = settings.password_file.read_text(encoding="utf-8").rstrip("\n")
    except (OSError, UnicodeDecodeError) as exc:
        raise SettingsError(
            f"cannot read the password file {settings.password_file} "
            f"({type(exc).__name__}). Locally, `make up` creates it."
        ) from None
    if not password:
        raise SettingsError(f"the password file {settings.password_file} is empty")
    return password


def connection_options(
    settings: DatabaseSettings,
    *,
    statement_timeout_seconds: int = STATEMENT_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """The arguments for psycopg.connect(), also used by the connection pool of the API.

    The password file is read every time, so that a rotated password is picked up.
    """
    options = {
        "statement_timeout": f"{statement_timeout_seconds}s",
        "idle_in_transaction_session_timeout": f"{IDLE_IN_TRANSACTION_SECONDS}s",
        # Python cannot represent year 1 in UTC if it arrives in an earlier timezone.
        "timezone": "UTC",
        "search_path": SCHEMA,
    }
    return dict(
        host=settings.host,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DATABASE,
        user=settings.user,
        password=read_password(settings),
        # Only local containers so far. The password is not sent in clear text even
        # so, because the server requires SCRAM.
        sslmode="disable",
        gssencmode="disable",
        connect_timeout=CONNECT_TIMEOUT_SECONDS,
        keepalives=1,
        keepalives_idle=5,
        keepalives_interval=5,
        keepalives_count=3,
        # Keepalives only cover a silent connection, not data that is never
        # acknowledged. Linux only; ignored on macOS.
        tcp_user_timeout=DEAD_NETWORK_SECONDS * 1000,
        options=" ".join(f"-c {name}={value}" for name, value in options.items()),
        autocommit=True,
    )


def connect(
    settings: DatabaseSettings,
    *,
    statement_timeout_seconds: int = STATEMENT_TIMEOUT_SECONDS,
) -> Connection:
    """Open a connection in autocommit mode; callers open transactions explicitly."""
    return psycopg.connect(
        **connection_options(
            settings, statement_timeout_seconds=statement_timeout_seconds
        )
    )
