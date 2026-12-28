"""What the integration tests share: the local PostgreSQL and its container."""

import subprocess
import time
from collections.abc import Collection

import psycopg

from telemetry_pipeline.database import Connection, connect
from telemetry_pipeline.identity import IdentityMode
from telemetry_pipeline.settings import DatabaseRole, database_settings

CONTAINER = "telemetry-platform-postgres-1"


def connect_as(role: DatabaseRole) -> Connection:
    return connect(database_settings(IdentityMode.EMULATOR, role, {}))


def stored_keys(
    connection: Connection, keys: Collection[tuple[str, str, int]]
) -> set[tuple[str, str, int]]:
    """Which of these messages are stored. The primary key rules out duplicates."""
    rows = connection.execute(
        """
        SELECT device_id, boot_id::text, sequence_number FROM measurements
        JOIN unnest(%s::text[], %s::uuid[], %s::bigint[])
            AS wanted (device_id, boot_id, sequence_number)
            USING (device_id, boot_id, sequence_number)
        """,
        [list(column) for column in zip(*keys, strict=True)],
    ).fetchall()
    assert len(rows) == len(set(rows))
    return set(rows)


def docker(action: str) -> None:
    """Stop, start, pause or unpause the PostgreSQL container."""
    done = subprocess.run(
        ["docker", action, CONTAINER], capture_output=True, text=True, timeout=60
    )
    assert done.returncode == 0, done.stderr


def start_postgres() -> None:
    docker("start")
    deadline = time.monotonic() + 60
    while True:
        try:
            connect_as(DatabaseRole.MIGRATOR).close()
            return
        except psycopg.OperationalError:
            assert time.monotonic() < deadline, "PostgreSQL did not start again"
            time.sleep(0.5)
