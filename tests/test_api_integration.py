"""The API against the local PostgreSQL. Requires `make up`."""

import base64
import json
import random
import threading
import time
import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
from alert_events import Partition, at
from api_access import AUDIENCE, ISSUER, Answer, Client, Key, jwks_server, serve, wait_until
from database_access import connect_as, docker, start_postgres

from telemetry_api import authorization, cached_lists, queries
from telemetry_api.__main__ import (
    MAX_CONNECTIONS,
    POOL_CONNECTIONS,
    RECONNECT_SECONDS,
    build,
    create_pool,
    read_lists,
)
from telemetry_api.app import MAX_ALERTS_PAGE, MAX_HISTORY_PAGE
from telemetry_api.settings import TokenSettings
from telemetry_pipeline import alert_rules
from telemetry_pipeline.alert_store import apply_batch, evaluate_offline
from telemetry_pipeline.database import Connection
from telemetry_pipeline.decommission import decommission
from telemetry_pipeline.identity import IdentityMode
from telemetry_pipeline.settings import DatabaseRole, database_settings

pytestmark = pytest.mark.integration

START = datetime(2026, 12, 1, tzinfo=UTC)
RANGE = {"from_": "2026-12-01T00:00:00Z", "to": "2026-12-31T00:00:00Z"}
KEY = Key()


DATABASE = database_settings(IdentityMode.EMULATOR, DatabaseRole.API, {})


@pytest.fixture(scope="module", autouse=True)
def fast_refresh() -> Iterator[None]:
    """So that the tests do not wait 10 seconds for a change in the lists."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(cached_lists, "REFRESH_SECONDS", 0.2)
        yield


@pytest.fixture(scope="module")
def client() -> Iterator[Client]:
    """The API as `python -m telemetry_api` builds it, with its own role and pool."""
    with jwks_server([KEY]) as url:
        with serve(build(DATABASE, TokenSettings(ISSUER, AUDIENCE, url))) as client:
            wait_until(lambda: client.get("/health/ready").status == 200, 15)
            client.token = KEY.token()
            yield client


@pytest.fixture
def owner() -> Iterator[Connection]:
    with connect_as(DatabaseRole.MIGRATOR) as connection:
        yield connection


@pytest.fixture
def alerting() -> Iterator[Connection]:
    with connect_as(DatabaseRole.ALERTING) as connection:
        yield connection


@dataclass
class Device:
    """A device that no other test uses."""

    id: str = field(default_factory=lambda: f"api-{uuid.uuid4().hex[:12]}")
    boot_id: uuid.UUID = field(default_factory=uuid.uuid4)
    sent: int = 0

    def store(
        self, owner: Connection, *seconds: float, delay: float = 1, co2: float | None = None
    ) -> None:
        """One row for each time after START."""
        for second in seconds:
            self.sent += 1
            measured_at = START + timedelta(seconds=second)
            owner.execute(
                "INSERT INTO measurements VALUES (%s, %s, %s, %s, 21.5, 45, %s, %s)",
                [
                    *(self.boot_id, self.sent, measured_at),
                    *(measured_at + timedelta(seconds=delay), co2 or self.sent, self.id),
                ],
            )

    @property
    def history(self) -> str:
        return f"/api/v1/devices/{self.id}/measurements"


def stored(owner: Connection, device: Device) -> list[tuple[Any, ...]]:
    """The truth, sorted here and not by the query under test."""
    rows = owner.execute(
        "SELECT measured_at, sequence_number, boot_id, co2 FROM measurements "
        "WHERE device_id = %s",
        [device.id],
    ).fetchall()
    return sorted(rows, reverse=True)


def times(items: list[dict[str, Any]]) -> list[datetime]:
    return [datetime.fromisoformat(item["measured_at"]) for item in items]


def flat(pages: Iterator[list[dict[str, Any]]]) -> list[dict[str, Any]]:
    return [item for page in pages for item in page]


# Latest values


def as_of(client: Client, path: str) -> datetime:
    started = time.monotonic()
    answer = client.get(path, limit=1)
    assert answer.status == 200
    assert time.monotonic() - started < 1  # Never waits for the database.
    return datetime.fromisoformat(answer.body["as_of"])


def current(client: Client, owner: Connection, path: str, **parameters: Any) -> list[Any]:
    """All pages of a cached list, once it contains everything that is stored now."""
    [(now,)] = owner.execute("SELECT now()")
    wait_until(lambda: as_of(client, path) > now, 10)
    return list(client.pages(path, **parameters))


def test_devices_returns_latest_of_each_device(client, owner, alerting):
    normal, late, unknown_to_alerting = Device(), Device(), Device()
    partition = Partition()
    partition.device_id = normal.id
    apply_batch(alerting, [partition.event(0)])
    normal.store(owner, 0, 10, 20)
    late.store(owner, 100, 110)
    late.store(owner, 50, delay=900)  # Arrived last, but is not the latest value.
    unknown_to_alerting.store(owner, 5)

    listed = flat(iter(current(client, owner, "/api/v1/devices")))
    items = {item["device_id"]: item for item in listed}
    assert items[normal.id] == {
        "device_id": normal.id,
        "monitored": True,
        "last_seen_at": "2026-12-28T08:00:00Z",
        "latest": {
            "measured_at": "2026-12-01T00:00:20Z",
            "enqueued_at": "2026-12-01T00:00:21Z",
            "temperature": 21.5,
            "humidity": 45.0,
            "co2": 3.0,
        },
    }
    assert items[late.id]["latest"]["measured_at"] == "2026-12-01T00:01:50Z"
    # Listed although the alerting consumer has never seen it.
    assert items[unknown_to_alerting.id]["latest"]["co2"] == 1.0
    assert items[unknown_to_alerting.id]["monitored"] is None
    assert items[unknown_to_alerting.id]["last_seen_at"] is None


@pytest.mark.parametrize("limit", [1000, 7])
def test_devices_pages_list_every_device_once(client, owner, limit):
    for _ in range(8):
        Device().store(owner, 0, 10)
    expected = owner.execute(
        "SELECT device_id, max(measured_at) FROM measurements GROUP BY 1 ORDER BY 1"
    ).fetchall()
    pages = current(client, owner, "/api/v1/devices", limit=limit)
    assert all(len(page) == limit for page in pages[:-1])
    items = [item for page in pages for item in page]
    assert [
        (item["device_id"], *times([item["latest"]])) for item in items
    ] == expected


# History


@pytest.mark.parametrize("limit", [1, 2, 3, 7, MAX_HISTORY_PAGE])
def test_history_pages_equal_one_query(client, owner, limit):
    device = Device()
    device.store(owner, *range(0, 100, 10))
    # Six rows with one time. The two boots also use the same numbers, 11 to 13, so that
    # pages end between rows that differ only in boot_id.
    for co2 in (500, 600):
        device.boot_id, device.sent = uuid.uuid4(), 10
        for offset in range(3):
            device.store(owner, 200, co2=co2 + offset)
    device.store(owner, 300)
    items = flat(client.pages(device.history, **RANGE, limit=limit))
    expected = stored(owner, device)
    assert len(expected) == 17
    assert len({row[:2] for row in expected}) == 14
    assert [(item["co2"], *times([item])) for item in items] == [
        (co2, measured_at) for measured_at, _, _, co2 in expected
    ]


def test_history_range_includes_the_start_and_not_the_end(client, owner):
    device = Device()
    device.store(owner, 0, 10, 20, 30)
    answer = client.get(
        device.history, from_="2026-12-01T00:00:10Z", to="2026-12-01T01:00:30%2B01:00"
    )
    assert answer.status == 422  # Encoded twice. It must not be guessed at.
    answer = client.get(
        device.history, from_="2026-12-01T00:00:10Z", to="2026-12-01T01:00:30+01:00"
    )
    assert [item["co2"] for item in answer.body["items"]] == [3, 2]
    assert answer.body["next_cursor"] is None


def test_rows_that_arrive_between_pages_cause_no_duplicates(client, owner):
    device = Device()
    device.store(owner, *range(0, 60, 10))
    first = client.get(device.history, **RANGE, limit=3).body
    device.store(owner, 5, 45, 70)  # Before, inside and after what was read.
    second = client.get(device.history, **RANGE, cursor=first["next_cursor"]).body
    seconds = [
        (time - START).total_seconds() for time in times(first["items"] + second["items"])
    ]
    assert seconds == [50, 40, 30, 20, 10, 5, 0]


def test_unknown_device(client, owner, alerting):
    assert client.get(Device().history, **RANGE).status == 404
    assert client.get(f"/api/v1/devices/{Device().id}/alerts", **RANGE).status == 404
    # Known, but without anything in the range.
    device = Device()
    device.store(owner, 0)
    old = {"from_": "2025-01-01T00:00:00Z", "to": "2025-01-02T00:00:00Z"}
    for path in (device.history, f"/api/v1/devices/{device.id}/alerts"):
        answer = client.get(path, **old)
        assert (answer.status, answer.body) == (200, {"items": [], "next_cursor": None})
    partition = Partition()  # Only alerting knows it.
    apply_batch(alerting, [partition.event(0)])
    path = f"/api/v1/devices/{partition.device_id}/measurements"
    assert client.get(path, **RANGE).status == 200


# Cursors


def make_cursor(*position: Any) -> str:
    text = json.dumps(position, default=str).encode()
    return base64.urlsafe_b64encode(text).decode().rstrip("=")


def keys(items: list[dict[str, Any]]) -> set[str]:
    return {json.dumps(item, sort_keys=True) for item in items}


def test_altered_cursor_returns_only_a_subset(client, owner):
    device, other = Device(), Device()
    device.store(owner, *range(0, 200, 10))
    other.store(owner, *range(5, 205, 10))
    parameters = {"from_": "2026-12-01T00:00:50Z", "to": "2026-12-01T00:02:00Z"}
    allowed = keys(client.get(device.history, **parameters).body["items"])
    assert len(allowed) == 7

    theirs = client.get(other.history, **RANGE, limit=1).body["next_cursor"]
    last = "ffffffff-ffff-ffff-ffff-ffffffffffff"
    attempts = {
        "another device's": theirs,
        "after the range": make_cursor("9999-12-31T23:59:59Z", 2**63 - 1, last),
        "at the end": make_cursor("2026-12-01T00:02:00Z", 2**63 - 1, last),
        "in the range": make_cursor("2026-12-01T00:01:00Z", 2**63 - 1, last),
        "at the start": make_cursor("2026-12-01T00:00:50Z", 2**63 - 1, last),
        "before the range": make_cursor("2026-12-01T00:00:10Z", 2**63 - 1, last),
        "the first time there is": make_cursor("0001-01-01T00:00:00Z", 0, last),
    }
    sizes = {}
    for name, text in attempts.items():
        answer = client.get(device.history, **parameters, cursor=text)
        assert answer.status == 200, name
        found = keys(answer.body["items"])
        assert found <= allowed, name
        sizes[name] = len(found)
    assert sizes == {
        "another device's": 7,
        "after the range": 7,
        "at the end": 7,
        "in the range": 2,
        "at the start": 1,
        "before the range": 0,
        "the first time there is": 0,
    }
    # The page and the range keep their limits.
    text = attempts["after the range"]
    too_many = MAX_HISTORY_PAGE + 1
    assert client.get(device.history, **RANGE, limit=too_many, cursor=text).status == 422
    wide = {"from_": "2026-01-01T00:00:00Z", "to": "2026-12-31T00:00:00Z"}
    assert client.get(device.history, **wide, cursor=text).status == 422
    # The last id in the list of devices gives nothing, and the first one everything.
    assert client.get("/api/v1/devices", cursor=make_cursor("z" * 64)).body["items"] == []


def test_altered_cursor_between_equal_rows_returns_only_a_subset(client, owner):
    """Two boots with the same time and the same numbers, 1 to 5."""
    device = Device()
    for co2 in (500, 600):
        device.boot_id, device.sent = uuid.uuid4(), 0
        for offset in range(5):
            device.store(owner, 10, co2=co2 + offset)
    expected = stored(owner, device)
    allowed = [row[3] for row in expected]
    for index, (measured_at, number, boot_id, _) in enumerate(expected):
        text = make_cursor(measured_at.isoformat(), number, boot_id)
        body = client.get(device.history, **RANGE, cursor=text).body
        assert [item["co2"] for item in body["items"]] == allowed[index + 1 :]
    # A boot and a number that do not exist, between those that do.
    first = "00000000-0000-0000-0000-000000000000"
    for position, count in (((3, first), 4), ((0, first), 0), ((99, first), 10)):
        text = make_cursor("2026-12-01T00:00:10Z", *position)
        body = client.get(device.history, **RANGE, cursor=text).body
        assert [item["co2"] for item in body["items"]] == allowed[10 - count :]
    # The equal rows are outside the requested range.
    later = {"from_": "2026-12-01T00:00:11Z", "to": "2026-12-02T00:00:00Z"}
    text = make_cursor("2026-12-01T00:00:10Z", 99, first)
    assert client.get(device.history, **later, cursor=text).body["items"] == []


@pytest.mark.parametrize("before", [0, 1000], ids=["at the start", "after 1000 rows"])
def test_a_stopped_clock_does_not_slow_the_history_down(owner, before):
    """Fails if a page reads all rows with the same time. ADR 005 has the slow plan."""
    device, rows, limit = Device(), 20_000, MAX_HISTORY_PAGE
    owner.execute(
        "INSERT INTO measurements SELECT %s, n, "
        "%s::timestamptz + least(n, %s) * interval '1 second', now(), 21, 45, n, %s "
        # Not in the order of the index, as with many devices.
        "FROM generate_series(1, %s) AS n ORDER BY random()",
        [device.boot_id, START, before, device.id, rows + before],
    )
    statements: list[tuple[str, dict[str, Any]]] = []
    stopped = START + timedelta(seconds=before)
    with connect_as(DatabaseRole.API) as connection:
        original = queries._fetch

        def record(connection: Connection, query: str, parameters: dict[str, Any]) -> Any:
            statements.append((query, parameters))
            return original(connection, query, parameters)

        access = authorization.Access(device_ids=(device.id,))
        end = START + timedelta(days=31)
        for statistics in ("outdated", "fresh"):
            if statistics == "fresh":
                owner.execute("ANALYZE measurements")
            for number in (None, before + rows // 2, before + 3):
                after = number and (stopped, number, device.boot_id)
                statements.clear()
                with pytest.MonkeyPatch.context() as patch:
                    patch.setattr(queries, "_fetch", record)
                    found = queries.measurements(
                        connection, access, START, end, after, limit + 1
                    )
                newest = number - 1 if number else before + rows
                expected = list(range(newest, max(newest - limit - 1, 0), -1))
                assert [row["sequence_number"] for row in found] == expected
                read = sum(buffers(connection, *statement) for statement in statements)
                assert read < 1.2 * limit + 20, (statistics, number, read)


def buffers(connection: Connection, query: str, parameters: dict[str, Any]) -> int:
    """How many pages a query reads, from the cache or not."""
    explain = f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {query}"
    [(plan,)] = connection.execute(explain, parameters)
    top = plan[0]["Plan"]
    return top["Shared Hit Blocks"] + top["Shared Read Blocks"]


def test_cursor_does_not_replace_authorization(client, owner):
    device = Device()
    device.store(owner, 0, 10, 20)
    text = client.get(device.history, **RANGE, limit=1).body["next_cursor"]
    assert client.get(device.history, **RANGE, cursor=text).status == 200
    anonymous = Client(client.port)
    assert anonymous.get(device.history, **RANGE, cursor=text).status == 401
    without_scope = KEY.token(scp="other")
    answer = client.get(device.history, **RANGE, cursor=text, token=without_scope)
    assert answer.status == 403


# Alerts


def watch(alerting: Connection, partition: Partition, *seconds: int) -> None:
    for second in seconds:
        evaluate_offline(
            alerting, partition.event_hub, "0", end=partition.sent, now=at(second)
        )


@pytest.fixture
def alerts_of_a_device(alerting) -> Partition:
    """CO2: closed, then open. Offline: closed, then open. In real consumer code."""
    partition = Partition()
    apply_batch(alerting, partition.series(0, 700, 1500))  # Opens at 600.
    apply_batch(alerting, partition.series(710, 1400, 500))  # Closes at 1310.
    watch(alerting, partition, *range(1400, 2701, 100))  # Offline at 2600.
    apply_batch(alerting, partition.series(3000, 3700, 1500))  # Back, and open at 3600.
    watch(alerting, partition, *range(3700, 5001, 100))  # Offline at 4900.
    return partition


def summary(items: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
    def seconds(text: str | None) -> float | None:
        return text and (datetime.fromisoformat(text) - at(0)).total_seconds()

    return [
        (
            item["alert_type"],
            seconds(item["opened_at"]),
            seconds(item["closed_at"]),
            item["close_reason"],
        )
        for item in items
    ]


CLOSED = [("offline", 2600, 3000, "recovered"), ("co2_high", 600, 1310, "recovered")]
OPEN = [("offline", 4900, None, None), ("co2_high", 3600, None, None)]


def test_open_alerts_match_device_state(client, owner, alerting, alerts_of_a_device):
    everything = flat(iter(current(client, owner, "/api/v1/alerts/open", limit=1000)))
    device_id = alerts_of_a_device.device_id
    mine = [item for item in everything if item["device_id"] == device_id]
    assert summary(mine) == OPEN
    assert mine[1]["co2"] == 1500
    assert mine[1]["condition_since"] == at(3000).isoformat().replace("+00:00", "Z")

    # The same as what the history says, for all devices of all tests.
    expected = owner.execute(
        "SELECT device_id, alert_type FROM alert_transitions "
        # Other tests store alerts without a state.
        "WHERE device_id IN (SELECT device_id FROM alert_devices) "
        "GROUP BY device_id, alert_type, episode HAVING count(*) = 1 AND "
        "min(transition) = 'opened'"
    ).fetchall()
    assert sorted((i["device_id"], i["alert_type"]) for i in everything) == sorted(expected)
    assert flat(client.pages("/api/v1/alerts/open", limit=2)) == everything
    opened = [item["opened_at"] for item in everything]
    assert [datetime.fromisoformat(text) for text in opened] == sorted(
        map(datetime.fromisoformat, opened), reverse=True
    )

    decommission(alerting, device_id)
    everything = flat(iter(current(client, owner, "/api/v1/alerts/open", limit=1000)))
    assert not [item for item in everything if item["device_id"] == device_id]


@pytest.mark.parametrize("limit", [1, 3, MAX_ALERTS_PAGE])
def test_alert_history_pages(client, alerts_of_a_device, limit):
    path = f"/api/v1/devices/{alerts_of_a_device.device_id}/alerts"
    items = flat(client.pages(path, **RANGE, limit=limit))
    assert summary(items) == [OPEN[0], OPEN[1], CLOSED[0], CLOSED[1]]


@pytest.mark.parametrize(
    ("start", "end", "expected"),
    [
        (0, 600, []),  # The end is not included.
        (0, 601, [CLOSED[1]]),
        (1000, 1001, [CLOSED[1]]),  # Began before and ended after the range.
        (1310, 2600, []),  # Closed at the start.
        (2700, 3601, [OPEN[1], CLOSED[0]]),
        (100_000, 100_001, OPEN),  # Still open long afterwards.
    ],
)
def test_alert_history_includes_overlapping_alerts(
    client, alerts_of_a_device, start, end, expected
):
    path = f"/api/v1/devices/{alerts_of_a_device.device_id}/alerts"
    answer = client.get(path, from_=at(start).isoformat(), to=at(end).isoformat())
    assert summary(answer.body["items"]) == expected


def test_altered_alert_cursor_returns_only_a_subset(client, alerts_of_a_device):
    path = f"/api/v1/devices/{alerts_of_a_device.device_id}/alerts"
    parameters = {"from_": at(0).isoformat(), "to": at(1000).isoformat()}
    for text in (make_cursor("9999-12-31T23:59:59Z", 2**63 - 1),):
        answer = client.get(path, **parameters, cursor=text)
        assert summary(answer.body["items"]) == [CLOSED[1]]


def store_alerts(
    owner: Connection, device_id: str, alert_type: str, times: list[int], *, open_: bool
) -> None:
    """Episodes from pairs of times. The last one can still be open."""
    rows = [
        (device_id, alert_type, 1 + index // 2, *how, at(second))
        for index, second in enumerate(times)
        for how in [("closed", "recovered") if index % 2 else ("opened", None)]
    ]
    assert len(times) % 2 == open_
    with owner.cursor() as cursor:
        cursor.executemany(
            "INSERT INTO alert_transitions "
            "(device_id, alert_type, episode, transition, close_reason, triggered_at) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            sorted(rows, key=lambda row: row[-1]),
        )


# Reads every alert of the device, as the API must not.
EVERY_OVERLAPPING_ALERT = """
    SELECT opened.alert_type, opened.triggered_at, closed.triggered_at
    FROM alert_transitions opened LEFT JOIN alert_transitions closed
      ON (closed.device_id, closed.alert_type, closed.episode, closed.transition)
       = (opened.device_id, opened.alert_type, opened.episode, 'closed')
    WHERE opened.device_id = %(id)s AND opened.transition = 'opened'
      AND opened.triggered_at < %(end)s
      AND (closed.triggered_at IS NULL OR closed.triggered_at > %(start)s)
    ORDER BY opened.triggered_at DESC, opened.id DESC
"""


def test_alert_history_equals_a_search_of_everything(client, owner):
    """Random alerts and ranges. The same seed each time."""
    choose = random.Random(7)
    sizes = []
    for _ in range(25):
        device_id = Device().id
        for alert_type in ("co2_high", "offline"):
            count = choose.randrange(0, 24)
            times = sorted(choose.sample(range(1, 1000), count))
            store_alerts(owner, device_id, alert_type, times, open_=count % 2 == 1)
        for _ in range(8):
            start, end = sorted(choose.sample(range(0, 1100), 2))
            parameters = {"id": device_id, "start": at(start), "end": at(end)}
            expected = owner.execute(EVERY_OVERLAPPING_ALERT, parameters).fetchall()
            if not expected:  # Then the device may be unknown.
                continue
            sizes.append(len(expected))
            items = flat(
                client.pages(
                    f"/api/v1/devices/{device_id}/alerts",
                    from_=at(start).isoformat(),
                    to=at(end).isoformat(),
                    limit=choose.choice([1, 2, 3, MAX_ALERTS_PAGE]),
                )
            )
            assert [
                (
                    item["alert_type"],
                    datetime.fromisoformat(item["opened_at"]),
                    item["closed_at"] and datetime.fromisoformat(item["closed_at"]),
                )
                for item in items
            ] == expected
    assert len(sizes) > 100
    assert max(sizes) > 10


def test_old_alerts_do_not_slow_the_alert_history_down(client, owner):
    """Fails if a page reads the alerts of the device from before the range."""
    device = Device()
    device.store(owner, 0)
    # 3,000 old alerts of one type only, closed, and then one that is open.
    times = [*range(0, 60_000, 10), 60_005]
    store_alerts(owner, device.id, "co2_high", times, open_=True)
    end = at(200_000)
    cases = {
        "still open, from long before": (at(100_000), 1),
        "closed inside the range": (at(59_985), 2),
        "a full page": (at(0), MAX_ALERTS_PAGE + 1),
    }
    access = authorization.Access(device_ids=(device.id,))
    statements: list[tuple[str, dict[str, Any]]] = []
    original = queries._fetch

    def record(connection: Connection, query: str, parameters: dict[str, Any]) -> Any:
        statements.append((query, parameters))
        return original(connection, query, parameters)

    with connect_as(DatabaseRole.API) as connection:
        for statistics in ("outdated", "fresh"):
            if statistics == "fresh":
                owner.execute("ANALYZE alert_transitions")
            for name, (start, expected) in cases.items():
                for after in (None, (end, 2**62)):  # The same rows, as a later page.
                    statements.clear()
                    with pytest.MonkeyPatch.context() as patch:
                        patch.setattr(queries, "_fetch", record)
                        rows = queries.alerts(
                            connection, access, start, end, after, MAX_ALERTS_PAGE + 1
                        )
                    assert len(rows) == expected, name
                    read = sum(buffers(connection, *item) for item in statements)
                    # From the cache and more than once: 5 pages to find each end.
                    assert read < 30 + 7 * expected, (statistics, name, read)
    # Only closed alerts before the range: an empty page.
    other = Device()
    other.store(owner, 0)
    store_alerts(owner, other.id, "co2_high", times[:-1], open_=False)
    parameters = {"device_id": other.id, "start": at(100_000), "end": end, "rows": 51}
    with connect_as(DatabaseRole.API) as connection:
        assert buffers(connection, queries.ALERTS, parameters) < 30
    path = f"/api/v1/devices/{other.id}/alerts"
    answer = client.get(path, from_=at(100_000).isoformat(), to=end.isoformat())
    assert (answer.status, answer.body["items"]) == (200, [])


# The role


def test_api_role_limits(owner):
    tables = [
        *("measurements", "dead_letters", "replay_attempts", "schema_migrations"),
        *("alert_devices", "alert_partitions", "alert_transitions"),
    ]
    with connect_as(DatabaseRole.API) as connection:
        for statement in [
            "SELECT * FROM dead_letters",
            "SELECT reason FROM dead_letters",
            "SELECT count(*) FROM dead_letters",
            "SELECT * FROM replay_attempts",
            "SELECT * FROM alert_partitions",
            "SELECT superseded_boots FROM alert_devices",
            "SELECT device_id FROM alert_devices FOR UPDATE",
            "INSERT INTO measurements (device_id) VALUES ('x')",
            "INSERT INTO alert_transitions (device_id) VALUES ('x')",
            "UPDATE measurements SET co2 = 0",
            "UPDATE alert_devices SET monitored = false",
            *(
                f"{verb} {table}"
                for verb in ("DELETE FROM", "TRUNCATE", "DROP TABLE")
                for table in tables
            ),
            "ALTER TABLE measurements ADD COLUMN extra text",
            "CREATE TABLE extra (id int)",
            "CREATE TABLE public.extra (id int)",
            "CREATE TEMPORARY TABLE extra (id int)",
            "CREATE SCHEMA extra",
            "SET ROLE telemetry_migrator",
        ]:
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                connection.execute(statement)


def test_api_grants_are_exact(owner):
    tables = owner.execute(
        "SELECT table_name, privilege_type FROM information_schema.role_table_grants "
        "WHERE grantee = 'telemetry_api' ORDER BY 1"
    ).fetchall()
    assert tables == [
        (name, "SELECT")
        for name in ("alert_transitions", "measurements", "schema_migrations")
    ]
    columns = owner.execute(
        "SELECT column_name, privilege_type FROM information_schema.role_column_grants "
        "WHERE grantee = 'telemetry_api' AND table_name = 'alert_devices' ORDER BY 1"
    ).fetchall()
    assert columns == [
        (name, "SELECT")
        for name in (
            *("co2_episode", "co2_open", "device_id", "last_seen_at", "monitored"),
            *("offline_episode", "offline_open"),
        )
    ]
    limit = "SELECT rolconnlimit FROM pg_roles WHERE rolname = 'telemetry_api'"
    assert owner.execute(limit).fetchone() == (12,)
    assert 12 == 4 * MAX_CONNECTIONS
    assert MAX_CONNECTIONS == POOL_CONNECTIONS + 1  # And the one for the lists.


def test_only_the_refresh_has_a_longer_statement_timeout(monkeypatch):
    def timeout(connection: Connection) -> str:
        [(value,)] = connection.execute("SHOW statement_timeout")
        return value

    monkeypatch.setattr(queries, "lists", timeout)
    assert read_lists(DATABASE) == "1min"
    with create_pool(DATABASE) as pool, pool.connection() as connection:
        assert timeout(connection) == "3s"


# Outages. Last, because they interrupt every connection.


def test_database_outage(client, owner):
    device = Device()
    device.store(owner, 0)
    paths = [device.history, f"/api/v1/devices/{device.id}/alerts"]
    cached = ("/api/v1/devices", "/api/v1/alerts/open")

    def get(path: str) -> Answer:
        return client.get(path, **RANGE)

    def ages() -> set[datetime]:
        return {as_of(client, path) for path in cached}

    assert [get(path).status for path in paths] == [200] * 2
    before = max(ages())
    wait_until(lambda: min(ages()) > before, 5)
    docker("stop")
    try:
        stopped, last = time.monotonic(), ages()
        while time.monotonic() - stopped < RECONNECT_SECONDS + 3:
            started = time.monotonic()
            with ThreadPoolExecutor(len(paths)) as executor:
                answers = list(executor.map(get, paths))
            assert time.monotonic() - started < 3
            for answer in answers:
                assert answer.status == 503
                assert answer.headers["content-type"] == "application/problem+json"
            assert client.get("/health/live").status == 200
            assert client.get("/health/ready").status == 200
            assert ages() == last  # The old lists, with their age.
        assert len(last) == 1
        # A pod that starts now has no lists yet.
        with (
            jwks_server([KEY]) as url,
            serve(build(DATABASE, TokenSettings(ISSUER, AUDIENCE, url))) as new,
        ):
            time.sleep(3)  # Longer than one attempt to load everything.
            for path in ("/health/ready", *cached):
                answer = new.get(path, token=KEY.token())
                assert answer.status == 503
                assert answer.headers["content-type"] == "application/problem+json"
                assert answer.headers["retry-after"] == "5"
            assert new.get("/health/live").status == 200
            start_postgres()
            wait_until(lambda: new.get("/health/ready").status == 200, 15)
            assert new.get("/api/v1/devices", token=KEY.token()).status == 200
    finally:
        start_postgres()
    started = time.monotonic()
    wait_until(lambda: [get(path).status for path in paths] == [200] * 2, 15)
    wait_until(lambda: min(ages()) > max(last), 15)
    print(f"works again after {time.monotonic() - started:.1f} s")


def test_a_frozen_database_does_not_block_the_api(client, owner):
    """The connections stay open, but nothing answers."""
    device = Device()
    device.store(owner, 0)
    answers: list[Answer] = []

    def get() -> None:
        answers.append(client.get(device.history, **RANGE, timeout=60))

    threads = [threading.Thread(target=get) for _ in range(30)]
    docker("pause")
    try:
        for thread in threads:
            thread.start()
        # At most one request per connection hangs. The others give up after 2 seconds.
        wait_until(lambda: len(answers) >= len(threads) - POOL_CONNECTIONS, 10)
        assert {answer.status for answer in answers} == {503}
        for path in ("/health/live", "/health/ready", "/api/v1/alerts/open"):
            started = time.monotonic()
            assert client.get(path).status == 200
            assert time.monotonic() - started < 1
    finally:
        docker("unpause")
    for thread in threads:
        thread.join(40)
    assert len(answers) == len(threads)
    wait_until(lambda: client.get(device.history, **RANGE).status == 200, 15)
