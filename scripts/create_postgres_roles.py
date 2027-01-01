"""Create the roles and the schema in the local PostgreSQL. Safe to run again.

This is the only program that connects as the superuser. In Azure, the Entra
administrator creates the roles instead.
"""

import os
import sys

import psycopg
from psycopg import sql

from telemetry_pipeline.database import SCHEMA, connect, read_password
from telemetry_pipeline.identity import IdentityMode
from telemetry_pipeline.settings import (
    POSTGRES_DATABASE,
    POSTGRES_PASSWORD_DIRECTORY,
    DatabaseRole,
    DatabaseSettings,
    SettingsError,
    database_settings,
)

SUPERUSER = "postgres"
# (2 pods + 1 new + 1 stopping) x 3 connections: 2 for requests and 1 to refresh the
# cached lists. The API can then never take the connections that the consumers need.
# ADR 005 has the whole calculation.
CONNECTION_LIMITS = {DatabaseRole.API: 12}


def create_roles(connection: psycopg.Connection) -> None:
    for role in DatabaseRole:
        name = sql.Identifier(role.value)
        exists = connection.execute(
            "SELECT FROM pg_roles WHERE rolname = %s", [role.value]
        ).fetchone()
        if exists is None:
            connection.execute(sql.SQL("CREATE ROLE {} LOGIN").format(name))
        # Hashes the password on this side, so that the server never sees it and
        # cannot log it.
        password = read_password(database_settings(IdentityMode.EMULATOR, role, {}))
        connection.pgconn.change_password(role.value.encode(), password.encode())
        connection.execute(
            sql.SQL("ALTER ROLE {} CONNECTION LIMIT {}").format(
                name, sql.Literal(CONNECTION_LIMITS.get(role, -1))
            )
        )

    database, schema = sql.Identifier(POSTGRES_DATABASE), sql.Identifier(SCHEMA)
    # By default everyone may connect and create temporary tables.
    connection.execute(sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(database))
    connection.execute("REVOKE ALL ON SCHEMA public FROM PUBLIC")
    roles = sql.SQL(", ").join(sql.Identifier(role.value) for role in DatabaseRole)
    connection.execute(
        sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(database, roles)
    )
    connection.execute(
        sql.SQL("CREATE SCHEMA IF NOT EXISTS {} AUTHORIZATION {}").format(
            schema, sql.Identifier(DatabaseRole.MIGRATOR.value)
        )
    )


def main() -> None:
    try:
        host = database_settings(
            IdentityMode.EMULATOR, DatabaseRole.MIGRATOR, os.environ
        ).host
        settings = DatabaseSettings(
            host, SUPERUSER, POSTGRES_PASSWORD_DIRECTORY / SUPERUSER
        )
        with connect(settings) as connection:
            create_roles(connection)
    except psycopg.OperationalError as exc:
        sys.exit(
            f"cannot prepare PostgreSQL: {exc}\nIf the password files were deleted, run "
            "`make down` and then `make up`. That also deletes the stored data."
        )
    except (SettingsError, psycopg.Error) as exc:
        sys.exit(f"cannot prepare PostgreSQL: {exc}")
    print("The PostgreSQL roles are ready")


if __name__ == "__main__":
    main()
