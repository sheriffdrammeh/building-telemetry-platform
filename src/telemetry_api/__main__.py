"""Serve the read-only API.

    uv run python -m telemetry_api --mode emulator

Needs TELEMETRY_API_ISSUER, TELEMETRY_API_AUDIENCE and TELEMETRY_API_JWKS_URL.
"""

import argparse
import logging
import os
import sys
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager

import uvicorn
from fastapi import FastAPI
from psycopg_pool import ConnectionPool

from telemetry_api import queries
from telemetry_api.app import create_app
from telemetry_api.auth import Verifier
from telemetry_api.cached_lists import CachedLists, Snapshot
from telemetry_api.http_protocol import LimitedH11Protocol
from telemetry_api.jwks import KeyCache, download
from telemetry_api.request_log import log as request_log
from telemetry_api.settings import TokenSettings, token_settings
from telemetry_pipeline.database import (
    RETRYABLE_ERRORS,
    Connection,
    connect,
    connection_options,
)
from telemetry_pipeline.identity import IdentityMode
from telemetry_pipeline.migrate import MigrationError, require_current_schema
from telemetry_pipeline.settings import (
    DatabaseRole,
    DatabaseSettings,
    SettingsError,
    database_settings,
)

# Per pod: these for requests, and one that refreshes the cached lists. ADR 005 compares
# the total with what the database allows.
POOL_CONNECTIONS = 2
MAX_CONNECTIONS = POOL_CONNECTIONS + 1
STATEMENT_TIMEOUT_SECONDS = 3
# Only for the connection that refreshes the cached lists, which no request waits for. With
# cold caches it takes up to about 20 seconds on the planned disk.
REFRESH_TIMEOUT_SECONDS = 60
CONNECTION_WAIT_SECONDS = 2.0
# Fewer than the 40 threads for requests, so that some are always left.
MAX_WAITING_REQUESTS = 20
# By default the pause between attempts doubles for 5 minutes. After giving up, the next
# request starts a new attempt at once, so the API works again soon after the database.
RECONNECT_SECONDS = 10.0

_STARTUP_RETRY_SECONDS = 2.0

_log = logging.getLogger(__name__)


def create_pool(settings: DatabaseSettings) -> ConnectionPool[Connection]:
    def options() -> dict[str, object]:
        return {
            # Called for each connection, so a rotated password is picked up.
            **connection_options(
                settings, statement_timeout_seconds=STATEMENT_TIMEOUT_SECONDS
            ),
            # Plan each query for its own values, as EXPLAIN in the benchmark does.
            "prepare_threshold": None,
        }

    return ConnectionPool(
        kwargs=options,
        min_size=1,
        max_size=POOL_CONNECTIONS,
        timeout=CONNECTION_WAIT_SECONDS,
        max_waiting=MAX_WAITING_REQUESTS,
        reconnect_timeout=RECONNECT_SECONDS,
        # One round trip, so that a request does not get a connection that died earlier.
        check=ConnectionPool.check_connection,
        open=False,
        name="api",
    )


def read_lists(settings: DatabaseSettings) -> Snapshot:
    """On a new connection each time, so that it cannot be a dead one."""
    with connect(settings, statement_timeout_seconds=REFRESH_TIMEOUT_SECONDS) as connection:
        return queries.lists(connection)


class Startup:
    """Ready once the schema, the keys and the lists were good, and from then on.

    So a release that cannot work never replaces one that does, and an outage later does
    not take every pod out of service: the pods answer 503 themselves, and work again as
    soon as the database does.
    """

    def __init__(
        self, pool: ConnectionPool[Connection], keys: KeyCache, lists: CachedLists
    ) -> None:
        self._pool = pool
        self._keys = keys
        self._lists = lists
        self._ready = False
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="startup", daemon=True)

    def is_ready(self) -> bool:
        return self._ready

    @contextmanager
    def running(self) -> Iterator[None]:
        self._pool.open()
        self._keys.start()
        self._lists.start()
        self._thread.start()
        try:
            yield
        finally:
            self._stop.set()
            self._keys.stop()
            self._lists.stop()
            self._thread.join()
            self._pool.close()

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                with self._pool.connection() as connection:
                    require_current_schema(connection)
                if self._keys.usable() and self._lists.loaded():
                    self._ready = True
                    return
                missing = "lists" if self._keys.usable() else "token keys"
                _log.warning("not ready: no %s yet", missing)
            except (*RETRYABLE_ERRORS, MigrationError) as exc:
                _log.warning("not ready: %s", str(exc).strip())
            self._stop.wait(_STARTUP_RETRY_SECONDS)


def build(database: DatabaseSettings, tokens: TokenSettings) -> FastAPI:
    pool = create_pool(database)
    keys = KeyCache(lambda: download(tokens.jwks_url))
    lists = CachedLists(lambda: read_lists(database))
    startup = Startup(pool, keys, lists)
    return create_app(
        pool,
        lists,
        Verifier(keys, issuer=tokens.issuer, audience=tokens.audience),
        is_ready=startup.is_ready,
        resources=startup.running,
    )


def server(app: FastAPI, host: str, port: int) -> uvicorn.Server:
    return uvicorn.Server(
        uvicorn.Config(
            app,
            host=host,
            port=port,
            http=LimitedH11Protocol,
            ws="none",
            lifespan="on",
            # Its access log prints the query string. telemetry_api.request_log does not.
            access_log=False,
            log_config=None,
            server_header=False,
            proxy_headers=False,  # The address of the client is never used.
            timeout_graceful_shutdown=10,
        )
    )


def _configure_logging() -> None:
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")
    # Each line is a JSON object, so it gets no prefix.
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(message)s"))
    request_log.addHandler(handler)
    request_log.setLevel(logging.INFO)
    request_log.propagate = False


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="telemetry_api", description="Serve the read-only API.", allow_abbrev=False
    )
    parser.add_argument(
        "--mode", type=IdentityMode, choices=list(IdentityMode), required=True
    )
    parser.add_argument("--host", default="127.0.0.1", help="default: %(default)s")
    parser.add_argument("--port", type=int, default=8080, help="default: %(default)s")
    args = parser.parse_args(argv)
    _configure_logging()
    try:
        app = build(
            database_settings(args.mode, DatabaseRole.API, os.environ),
            token_settings(args.mode, os.environ),
        )
    except SettingsError as exc:
        sys.exit(f"telemetry_api: {exc}")
    server(app, args.host, args.port).run()


if __name__ == "__main__":
    main()
