"""Requests, errors and the log, through the real server. No database needed."""

import http.client
import json
import logging
import re
import socket
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import psycopg
import pytest
from api_access import AUDIENCE, ISSUER, Client, Key, serve

from telemetry_api import authorization, cursors, queries
from telemetry_api.app import MAX_ALERTS_PAGE, MAX_HISTORY_PAGE, create_app
from telemetry_api.auth import Verifier
from telemetry_api.authorization import Access, DeviceNotFound
from telemetry_api.cached_lists import MAX_AGE_SECONDS, CachedLists, Snapshot
from telemetry_api.http_protocol import MAX_HEAD_BYTES
from telemetry_api.jwks import KeyCache, parse_keys

KEY = Key()
RANGE = {"from_": "2026-12-01T00:00:00Z", "to": "2026-12-02T00:00:00Z"}
HISTORY = "/api/v1/devices/sensor-0001/measurements"
ALERTS = "/api/v1/devices/sensor-0001/alerts"
SECRET = "internal-detail"


class FakeDatabase:
    """Fails with `error`, or answers every query with no rows."""

    def __init__(self) -> None:
        self.error: Exception | None = None
        self.used = 0

    @contextmanager
    def connection(self) -> Iterator[None]:
        self.used += 1
        if self.error is not None:
            raise self.error
        yield None


AS_OF = datetime(2026, 12, 1, tzinfo=UTC)


def device(number: int) -> dict[str, Any]:
    values = {"temperature": 21.0, "humidity": 45.0, "co2": 600.0}
    times = {"measured_at": AS_OF, "enqueued_at": AS_OF}
    state = {"monitored": None, "last_seen_at": None}
    return {"device_id": f"sensor-{number:04d}", **values, **times, **state}


def open_alert(number: int) -> dict[str, Any]:
    """The higher the number, the older. Two of them always open at the same time."""
    opened = {"id": 100 - number, "opened_at": AS_OF - timedelta(hours=number // 2)}
    kind = {"alert_type": "offline", "condition_since": None, "co2": None}
    end = {"closed_at": None, "close_reason": None}
    return {"device_id": f"sensor-{number:04d}", **opened, **kind, **end}


def snapshot(count: int = 5, *, minutes: int = 0) -> Snapshot:
    return Snapshot(
        AS_OF + timedelta(minutes=minutes),
        [device(number) for number in range(count)],
        [open_alert(number) for number in range(count)],
    )


def cached_lists() -> CachedLists:
    lists = CachedLists(snapshot)
    lists.refresh()
    return lists


CACHED = ("/api/v1/devices", "/api/v1/alerts/open")


class Ready:
    value = True


@pytest.fixture(scope="module")
def running() -> Iterator[tuple[Client, FakeDatabase, Ready]]:
    database, ready = FakeDatabase(), Ready()
    keys = KeyCache(lambda: parse_keys({"keys": [KEY.jwk()]}))
    keys.refresh()
    verifier = Verifier(keys, issuer=ISSUER, audience=AUDIENCE)
    app = create_app(database, cached_lists(), verifier, is_ready=lambda: ready.value)
    with serve(app) as client:
        client.token = KEY.token()
        yield client, database, ready


@pytest.fixture
def client(running) -> Client:
    return running[0]


@pytest.fixture
def database(running, monkeypatch) -> Iterator[FakeDatabase]:
    database = running[1]
    for name in ("measurements", "alerts"):
        monkeypatch.setattr(queries, name, lambda *args: [])
    monkeypatch.setattr(queries, "device_exists", lambda *args: True)
    database.used = 0
    yield database
    database.error = None


def data_routes(client: Client) -> list[str]:
    """Every path that returns data, as documented, so a new one is included."""
    paths = client.get("/api/v1/openapi.json").body["paths"]
    assert len(paths) >= 4
    return [path.replace("{device_id}", "sensor-0001") for path in paths]


def parameters(path: str) -> dict[str, str]:
    return RANGE if "sensor-0001" in path else {}


def assert_problem(answer, status: int) -> dict:
    assert answer.status == status
    assert answer.headers["content-type"] == "application/problem+json"
    body = answer.body
    assert body["status"] == status
    assert body["type"].startswith("urn:telemetry:problem:")
    assert UUID(body["instance"].removeprefix("urn:uuid:"))
    assert set(body) <= {"type", "title", "status", "instance", "errors"}
    assert SECRET not in answer.text
    return body


# Access


def test_every_route_needs_a_valid_token(client, database):
    for path in [*data_routes(client), "/api/v1/openapi.json"]:
        for token in ("", "not-a-token", KEY.token(aud="other")):
            answer = Client(client.port).get(path, token=token, **parameters(path))
            body = assert_problem(answer, 401)
            assert body["title"] == "A valid bearer token is required"  # Not the reason.
            assert answer.headers["www-authenticate"] == "Bearer"
        answer = client.get(path, token=KEY.token(scp="other"), **parameters(path))
        assert_problem(answer, 403)
    assert database.used == 0


def test_the_token_is_checked_before_the_parameters(client):
    assert_problem(Client(client.port).get(HISTORY, limit="x"), 401)


def test_every_data_route_is_authorized(client, database, monkeypatch):
    """If authorize() allows nothing, no route may query anything else."""
    seen: list[Access] = []

    asked: list[str | None] = []

    def deny(caller, device_id=None):
        assert caller.id == "test-caller"
        asked.append(device_id)
        if device_id is not None:
            raise DeviceNotFound
        return Access(device_ids=())

    def record(connection, access, *args):
        seen.append(access)
        return []

    monkeypatch.setattr(authorization, "authorize", deny)
    for name in ("measurements", "alerts"):
        monkeypatch.setattr(queries, name, record)
    statuses = {
        path: client.get(path, **parameters(path)).status for path in data_routes(client)
    }
    assert statuses == {
        "/api/v1/devices": 200,
        "/api/v1/alerts/open": 200,
        HISTORY: 404,
        ALERTS: 404,
    }
    assert seen == []  # The routes for one device stop before their query.
    # Each route asked once, also those that answer from memory.
    assert sorted(map(str, asked)) == ["None", "None", "sensor-0001", "sensor-0001"]
    for path in CACHED:  # The lists in memory have rows, but this caller gets none.
        assert client.get(path).body["items"] == []


@pytest.mark.parametrize("path", CACHED)
def test_cached_lists_only_have_allowed_devices(client, monkeypatch, path):
    allowed = Access(device_ids=("sensor-0001", "sensor-0003"))
    monkeypatch.setattr(authorization, "authorize", lambda caller: allowed)
    pages = client.pages(path, limit=1)
    assert [[item["device_id"] for item in page] for page in pages] == [
        ["sensor-0001"],
        ["sensor-0003"],
    ]


@pytest.mark.parametrize("limit", [1, 2, 3, 5, 6])
@pytest.mark.parametrize("path", CACHED)
def test_pages_of_cached_lists(client, path, limit):
    pages = list(client.pages(path, limit=limit))
    assert all(len(page) == limit for page in pages[:-1])
    ids = [item["device_id"] for page in pages for item in page]
    assert ids == [f"sensor-{number:04d}" for number in range(5)]


def test_a_cursor_only_narrows_the_open_alerts(client):
    def ids(position: tuple[datetime, int]) -> list[str]:
        text = cursors.encode(cursors.ALERTS, position)
        items = client.get("/api/v1/alerts/open", cursor=text).body["items"]
        return [item["device_id"][-1] for item in items]

    # Positions that no row has: before, between and after them.
    assert ids((AS_OF + timedelta(days=9), 0)) == list("01234")
    assert ids((AS_OF, 100)) == list("1234")
    assert ids((AS_OF, 0)) == list("234")
    assert ids((AS_OF - timedelta(days=9), 2**62)) == []


def test_forbidden_and_unknown_devices_look_the_same(client, database, monkeypatch):
    monkeypatch.setattr(queries, "device_exists", lambda *args: False)
    unknown = assert_problem(client.get(HISTORY, **RANGE), 404)

    def deny(caller, device_id=None):
        raise DeviceNotFound

    monkeypatch.setattr(authorization, "authorize", deny)
    forbidden = assert_problem(client.get(HISTORY, **RANGE), 404)
    del unknown["instance"], forbidden["instance"]
    assert unknown == forbidden


# Parameters

START, END = RANGE["from_"], RANGE["to"]
INVALID = [
    ("/api/v1/devices", {"limit": 0}, "limit"),
    ("/api/v1/devices", {"limit": 1001}, "limit"),
    ("/api/v1/devices", {"limit": "many"}, "limit"),
    ("/api/v1/devices", {"limt": 10}, "limt"),
    ("/api/v1/alerts/open", {"limit": -1}, "limit"),
    ("/api/v1/alerts/open", {"cursor": "!"}, "cursor"),
    (HISTORY, {}, "from"),
    (HISTORY, {"from_": START}, "to"),
    (HISTORY, {"from_": "yesterday", "to": END}, "from"),
    (HISTORY, {"from_": "2026-12-01T00:00:00", "to": END}, "from"),
    (HISTORY, {"from_": "2026-W49-1", "to": END}, "from"),
    (HISTORY, {"from_": END, "to": START}, "to"),
    (HISTORY, {"from_": START, "to": START}, "to"),
    (HISTORY, {"from_": START, "to": "2027-01-01T00:00:01Z"}, "to"),
    (HISTORY, {**RANGE, "limit": MAX_HISTORY_PAGE + 1}, "limit"),
    (ALERTS, {**RANGE, "limit": MAX_ALERTS_PAGE + 1}, "limit"),
    (HISTORY, {**RANGE, "cursor": "x" * 201}, "cursor"),
    (ALERTS, {"from_": START, "to": "2027-03-03T00:00:01Z"}, "to"),
    ("/api/v1/devices/Sensor-1/measurements", RANGE, "device_id"),
    ("/api/v1/devices/ab/measurements", RANGE, "device_id"),
    (f"/api/v1/devices/{'a' * 65}/alerts", RANGE, "device_id"),
    ("/api/v1/devices/sensor-1'--/alerts", RANGE, "device_id"),
    ("/api/v1/devices/sensor-1%0A/alerts", RANGE, "device_id"),
    ("/api/v1/devices/sensor-1%00/alerts", RANGE, "device_id"),
]


@pytest.mark.parametrize(("path", "query", "parameter"), INVALID)
def test_invalid_parameters(client, database, path, query, parameter):
    body = assert_problem(client.get(path, **query), 422)
    assert parameter in [error["parameter"] for error in body["errors"]]
    assert database.used == 0


def test_the_value_of_an_invalid_parameter_is_not_repeated(client, database):
    answer = client.get(HISTORY, from_=SECRET, to=SECRET, limit=SECRET, cursor=SECRET)
    assert len(assert_problem(answer, 422)["errors"]) == 3
    assert_problem(client.get(HISTORY, **RANGE, cursor=SECRET), 422)


@pytest.mark.parametrize(
    ("path", "days"), [(HISTORY, "2027-01-01T00:00:00Z"), (ALERTS, "2027-03-03T00:00:00Z")]
)
def test_the_longest_range_is_accepted(client, database, path, days):
    assert client.get(path, from_=START, to=days).status == 200


POSITION = (datetime(2026, 12, 1, tzinfo=UTC), 5, UUID(int=1))


def test_cursor_round_trip():
    text = cursors.encode(cursors.MEASUREMENTS, POSITION)
    assert re.fullmatch(r"[A-Za-z0-9_-]+", text)
    assert len(text) < cursors.MAX_LENGTH
    assert cursors.decode(cursors.MEASUREMENTS, text) == POSITION


@pytest.mark.parametrize(
    "position",
    [
        [],
        ["2026-12-01T00:00:00Z", 5],
        ["2026-12-01T00:00:00Z", 5, str(UUID(int=1)), "sensor-0002"],
        ["2026-12-01T00:00:00Z", 2**63, str(UUID(int=1))],
        ["2026-12-01T00:00:00Z", -1, str(UUID(int=1))],
        ["2026-12-01T00:00:00Z", 5, "x' OR true --"],
        ["2026-12-01T00:00:00Z", str(UUID(int=1)), 5],
        ["2026-12-01", 5, str(UUID(int=1))],
        {"device_id": "sensor-0002"},
        None,
    ],
)
def test_malformed_cursors_are_refused(client, database, position):
    text = cursors.base64.urlsafe_b64encode(json.dumps(position).encode()).decode()
    body = assert_problem(client.get(HISTORY, **RANGE, cursor=text), 422)
    assert body["errors"] == [
        {"parameter": "cursor", "message": "is not a cursor of this list"}
    ]
    assert database.used == 0


def test_a_cursor_of_another_list_is_refused(client, database):
    text = cursors.encode(cursors.DEVICES, ("sensor-0001",))
    assert client.get("/api/v1/devices", cursor=text).status == 200
    assert_problem(client.get("/api/v1/alerts/open", cursor=text), 422)


# Errors


@pytest.mark.parametrize(
    "error",
    [
        psycopg.OperationalError(SECRET),
        psycopg.errors.QueryCanceled(SECRET),
        psycopg.errors.AdminShutdown(SECRET),
    ],
)
def test_database_errors(client, database, error):
    database.error = error
    for path in data_routes(client):
        answer = client.get(path, **parameters(path))
        if path in CACHED:  # From memory.
            assert answer.status == 200
            continue
        assert_problem(answer, 503)
        assert answer.headers["retry-after"] == "5"
    assert client.get("/health/live").status == 200
    assert client.get("/health/ready").status == 200


def test_unexpected_errors(client, database, caplog):
    database.error = ValueError(SECRET)
    with caplog.at_level(logging.INFO, logger="telemetry_api.requests"):
        assert_problem(client.get(HISTORY, **RANGE), 500)
    # The log says what and where, but not the message, which can quote a value.
    assert "ValueError" in caplog.text
    assert "test_api_requests.py" in caplog.text
    assert SECRET not in caplog.text


def test_errors_of_the_framework(client):
    assert_problem(client.get("/api/v1/unknown"), 404)
    assert_problem(client.get("/api/v1/devices/"), 404)
    assert_problem(client.get("/docs"), 404)
    for method in ("POST", "PUT", "PATCH", "DELETE"):
        answer = client.get("/api/v1/devices", method=method)
        assert_problem(answer, 405)
        assert answer.headers["allow"] == "GET"


def test_keys_unavailable(database):
    keys = KeyCache(lambda: {})
    verifier = Verifier(keys, issuer=ISSUER, audience=AUDIENCE)
    app = create_app(database, cached_lists(), verifier)
    with serve(app) as client:
        assert_problem(client.get("/api/v1/devices", token=KEY.token()), 503)


# Common to all responses


def test_security_headers(client, database):
    for path in ("/api/v1/devices", "/api/v1/unknown", "/health/live"):
        headers = client.get(path).headers
        assert headers["cache-control"] == "no-store"
        assert headers["x-content-type-options"] == "nosniff"
        assert headers["content-security-policy"].startswith("default-src 'none'")
        assert "server" not in headers
        assert not [name for name in headers if name.startswith("access-control-")]


def head(size: int, *, end: bytes = b"\r\n\r\n") -> bytes:
    """The head of a request, with exactly this many bytes."""
    start = b"GET /health/live HTTP/1.1\r\nHost: x\r\nX: "
    return start + b"x" * (size - len(start) - len(end)) + end


def exchange(port: int, *parts: bytes) -> tuple[int, dict[str, str], bytes]:
    """Send the parts one after the other, so that the server reads each on its own."""
    with socket.create_connection(("127.0.0.1", port), timeout=5) as connection:
        connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        for index, part in enumerate(parts):
            if index:
                time.sleep(0.05)
            connection.sendall(part)
        response = http.client.HTTPResponse(connection)
        response.begin()
        headers = {name.lower(): value for name, value in response.getheaders()}
        return response.status, headers, response.read()


def pieces(data: bytes, size: int = 5000) -> list[bytes]:
    return [data[first : first + size] for first in range(0, len(data), size)]


PADDED = b"GET /health/live HTTP/1.1\r\nHost: x\r\nX:" + b" " * MAX_HEAD_BYTES + b"x\r\n\r\n"


@pytest.mark.parametrize("split", [False, True], ids=["one read", "several reads"])
@pytest.mark.parametrize(
    ("data", "status"),
    [
        (head(MAX_HEAD_BYTES), 200),
        (head(MAX_HEAD_BYTES + 1), 431),
        (head(100_000), 431),
        (PADDED, 431),  # Large as sent, although the value is a single character.
        (head(MAX_HEAD_BYTES + 1, end=b""), 431),  # Never ends.
    ],
    ids=["at the limit", "one byte more", "100 KB", "spaces", "incomplete"],
)
def test_the_size_of_the_headers_is_limited(client, caplog, data, status, split):
    parts = pieces(data) if split else [data]
    with caplog.at_level(logging.INFO, logger="telemetry_api.requests"):
        if split and len(data) > 2 * MAX_HEAD_BYTES:
            parts = parts[:4]  # Refused by then, and the connection is closed.
        found, headers, body = exchange(client.port, *parts)
    assert found == status
    if status == 200:
        return
    assert headers["content-type"] == "application/problem+json"
    assert headers["cache-control"] == "no-store"
    assert headers["connection"] == "close"
    problem = json.loads(body)
    assert (problem["status"], problem["type"]) == (
        431,
        "urn:telemetry:problem:headers-too-large",
    )
    line = json.loads(caplog.records[-1].getMessage())
    assert line["request_id"] == problem["instance"].removeprefix("urn:uuid:")
    assert (line["status"], line["reason"]) == (431, "headers-too-large")


def test_a_second_request_on_a_connection_is_limited_too(client):
    with socket.create_connection(("127.0.0.1", client.port), timeout=5) as connection:
        for size, status in ((200, 200), (MAX_HEAD_BYTES + 1, 431)):
            connection.sendall(head(size))
            response = http.client.HTTPResponse(connection)
            response.begin()
            response.read()
            assert response.status == status
    # Both at once: the second one is still buffered while the first one is answered.
    both = head(200) + head(MAX_HEAD_BYTES + 1)
    with socket.create_connection(("127.0.0.1", client.port), timeout=5) as connection:
        connection.sendall(both)
        received = b""
        while chunk := connection.recv(65536):
            received += chunk
    assert re.findall(rb"HTTP/1.1 (\d+)", received) == [b"200", b"431"]


def test_malformed_http_is_a_problem_too(client):
    status, headers, body = exchange(client.port, b"not http\r\n\r\n")
    assert status == json.loads(body)["status"] == 400
    assert headers["content-type"] == "application/problem+json"


# The lists in memory


@contextmanager
def api_with(lists: CachedLists) -> Iterator[Client]:
    keys = KeyCache(lambda: parse_keys({"keys": [KEY.jwk()]}))
    keys.refresh()
    verifier = Verifier(keys, issuer=ISSUER, audience=AUDIENCE)
    with serve(create_app(FakeDatabase(), lists, verifier)) as client:
        client.token = KEY.token()
        yield client


def assert_lists_unavailable(client: Client) -> None:
    for path in CACHED:
        answer = client.get(path)
        assert_problem(answer, 503)
        assert answer.headers["retry-after"] == "5"


def test_without_lists_the_answer_is_503():
    def fail() -> Snapshot:
        raise psycopg.OperationalError(SECRET)

    lists = CachedLists(fail)
    lists.refresh()
    assert not lists.loaded()
    with api_with(lists) as client:
        assert_lists_unavailable(client)


def test_lists_are_served_for_five_minutes():
    now = 1000.0
    failing = False

    def fetch() -> Snapshot:
        nonlocal now
        now += 20  # A slow refresh. The age counts from its start.
        if failing:
            raise psycopg.OperationalError(SECRET)
        return snapshot()

    assert MAX_AGE_SECONDS == 300
    lists = CachedLists(fetch, clock=lambda: now)
    lists.refresh()
    failing = True
    with api_with(lists) as client:
        for now in (1020.0, 1299.9, 1300.0):
            assert [client.get(path).status for path in CACHED] == [200, 200]
        now = 1300.1
        assert_lists_unavailable(client)
        lists.refresh()  # Fails, so it makes nothing younger.
        assert_lists_unavailable(client)
        failing = False
        lists.refresh()
        assert [client.get(path).status for path in CACHED] == [200, 200]


def test_requests_do_not_wait_for_a_refresh():
    first, release = threading.Event(), threading.Event()

    def slow() -> Snapshot:
        if not first.is_set():
            first.set()
            return snapshot(1)
        release.wait(30)
        return snapshot(2, minutes=1)

    lists = CachedLists(slow)
    lists.refresh()
    refresh = threading.Thread(target=lists.refresh)
    refresh.start()
    try:
        with api_with(lists) as client:
            started = time.monotonic()
            for path in CACHED * 10:
                body = client.get(path).body
                assert (body["as_of"], len(body["items"])) == ("2026-12-01T00:00:00Z", 1)
            assert time.monotonic() - started < 2
            release.set()
            refresh.join(5)
            for path in CACHED:
                body = client.get(path).body
                assert (body["as_of"], len(body["items"])) == ("2026-12-01T00:01:00Z", 2)
    finally:
        release.set()


def test_a_failed_refresh_keeps_the_old_lists(caplog):
    results: list[Any] = [snapshot(3), *[OSError(SECRET)] * 3, snapshot(0, minutes=1)]

    def fetch() -> Snapshot:
        result = results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    lists = CachedLists(fetch)
    for _ in range(4):
        lists.refresh()
        assert lists.current() == snapshot(3)
    lists.refresh()
    assert lists.current() == snapshot(0, minutes=1)  # Replaced as a whole.
    # One line when it starts to fail and one when it works again, without details.
    assert len(caplog.records) == 2
    assert SECRET not in caplog.text


def test_readiness_does_not_query_the_database(running, database):
    client, _, ready = running
    database.error = psycopg.OperationalError("down")
    for _ in range(50):
        assert client.get("/health/ready").status == 200
        assert client.get("/health/live").status == 200
    assert database.used == 0
    ready.value = False
    try:
        assert_problem(client.get("/health/ready"), 503)
        assert client.get("/health/live").status == 200
    finally:
        ready.value = True


def test_log_has_no_token_or_query_values(client, database, caplog):
    with caplog.at_level(logging.INFO, logger="telemetry_api.requests"):
        client.get(HISTORY, **RANGE)
        client.get(HISTORY, **RANGE, cursor="secret-cursor")
        client.get("/api/v1/secret-path", secret="value")
        client.get("/health/live")
    lines = [json.loads(record.getMessage()) for record in caplog.records]
    template = "/api/v1/devices/{device_id}/measurements"
    assert [(line["path"], line["status"]) for line in lines] == [
        (template, 200),
        (template, 422),
        (None, 404),
    ]
    assert [line["caller"] for line in lines] == ["test-caller", "test-caller", None]
    assert set(lines[0]) == {
        *("request_id", "method", "path", "status", "duration_ms", "caller")
    }
    assert lines[1]["reason"] == "invalid-parameter"
    for text in (client.token, "sensor-0001", "2026-12-01", "secret"):
        assert text not in caplog.text


def test_the_reason_of_a_refused_token_is_logged(client, caplog):
    with caplog.at_level(logging.INFO, logger="telemetry_api.requests"):
        client.get("/api/v1/devices", token=KEY.token(aud="other"))
    assert json.loads(caplog.records[-1].getMessage())["reason"] == "wrong-audience"
