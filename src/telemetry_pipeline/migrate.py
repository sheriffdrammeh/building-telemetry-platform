"""Apply the numbered SQL files in migrations/ to the database.

    uv run python -m telemetry_pipeline.migrate --mode emulator

Run by `make up` and `make deploy`, and never by the consumer, whose role may not
change the schema.
"""

import argparse
import hashlib
import os
import re
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import psycopg

from telemetry_pipeline.database import Connection, connect
from telemetry_pipeline.identity import IdentityMode
from telemetry_pipeline.settings import DatabaseRole, SettingsError, database_settings

DIRECTORY = Path(__file__).parent / "migrations"

_FILE_NAME = re.compile(r"([0-9]{4})_[a-z0-9_]+\.sql")
# Any fixed number, as long as nothing else in this database uses it.
_LOCK_ID = 7_305_001
# Building an index takes longer than the statement timeout of the consumer allows.
_STATEMENT_TIMEOUT_SECONDS = 3600


class MigrationError(Exception):
    """The migrations and the database do not match."""


@dataclass(frozen=True, slots=True)
class Migration:
    version: int
    name: str
    sql: bytes

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.sql).hexdigest()


def load_migrations(directory: Path = DIRECTORY) -> list[Migration]:
    migrations = []
    for expected, path in enumerate(sorted(directory.glob("*.sql")), start=1):
        match = _FILE_NAME.fullmatch(path.name)
        if not match:
            raise MigrationError(f"{path.name} must be named like 0001_name.sql")
        if int(match[1]) != expected:
            raise MigrationError(f"expected migration {expected:04}, found {path.name}")
        migrations.append(Migration(expected, path.name, path.read_bytes()))
    return migrations


def migrate(connection: Connection, migrations: Sequence[Migration]) -> list[str]:
    """Apply what is missing, one transaction per file, and return the file names."""
    # Belongs to the session, so it is released even if this process is killed.
    connection.execute("SELECT pg_advisory_lock(%s)", [_LOCK_ID])
    connection.execute("""
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version integer PRIMARY KEY,
            name text NOT NULL,
            sha256 text NOT NULL,
            applied_at timestamptz NOT NULL DEFAULT now()
        )
    """)
    rows = connection.execute("SELECT version, sha256 FROM schema_migrations")
    applied = dict(rows.fetchall())
    if unknown := applied.keys() - {migration.version for migration in migrations}:
        raise MigrationError(f"the database is newer than this code: {sorted(unknown)}")

    names = []
    for migration in migrations:
        if migration.version in applied:
            if applied[migration.version] != migration.sha256:
                raise MigrationError(
                    f"{migration.name} was changed after it was applied; "
                    "add a new file instead"
                )
            continue
        with connection.transaction():
            # Fail rather than make every consumer queue behind a waiting DDL lock.
            connection.execute("SET LOCAL lock_timeout = '5s'")
            connection.execute(migration.sql)
            connection.execute(
                "INSERT INTO schema_migrations (version, name, sha256) "
                "VALUES (%s, %s, %s)",
                [migration.version, migration.name, migration.sha256],
            )
        names.append(migration.name)
    return names


def require_current_schema(connection: Connection) -> None:
    """Raise if the database lacks a migration that this code was built with.

    A newer database is fine, because migrations run before a deployment.
    """
    required = len(load_migrations())
    try:
        row = connection.execute("SELECT max(version) FROM schema_migrations").fetchone()
    except (psycopg.errors.UndefinedTable, psycopg.errors.InsufficientPrivilege):
        row = None
    version = (row and row[0]) or 0
    if version < required:
        raise MigrationError(
            f"the database has schema version {version}, but {required} is required. "
            "Locally, `make up` applies the migrations."
        )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="telemetry_pipeline.migrate", allow_abbrev=False
    )
    parser.add_argument(
        "--mode", type=IdentityMode, choices=list(IdentityMode), required=True
    )
    args = parser.parse_args(argv)
    try:
        settings = database_settings(args.mode, DatabaseRole.MIGRATOR, os.environ)
        with connect(
            settings, statement_timeout_seconds=_STATEMENT_TIMEOUT_SECONDS
        ) as connection:
            names = migrate(connection, load_migrations())
    except (SettingsError, MigrationError, psycopg.Error) as exc:
        sys.exit(f"migrate: {exc}")
    print(f"applied: {', '.join(names)}" if names else "the schema is up to date")


if __name__ == "__main__":
    main()
