"""Measure the API on 14 million rows. Run with `make benchmark` on an empty database.

500 devices for 3 days, as many devices as the platform is designed for, 5 of them for 31
days, and one more whose clock stands still for 31 days. The rows are inserted with the indexes in place and in the order in which they
would arrive, because both decide how many pages a query has to read.

It prints a report and changes nothing else. The latencies are of whole HTTP requests, from
a client in another process on the same machine.
"""

import http.client
import os
import socket
import statistics
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlencode
from uuid import UUID

from api_access import AUDIENCE, ISSUER, Client, Key, jwks_server, wait_until
from database_access import CONTAINER, connect_as

from telemetry_api import cursors, queries
from telemetry_api.__main__ import read_lists
from telemetry_api.app import MAX_ALERTS_PAGE, MAX_HISTORY_PAGE
from telemetry_pipeline.database import Connection, connect
from telemetry_pipeline.identity import IdentityMode
from telemetry_pipeline.settings import DatabaseRole, database_settings

DEVICES = 500
LONG_DEVICES = 5
INTERVAL = 10
PER_DAY = 86_400 // INTERVAL
DAYS, LONG_DAYS = 3, 31  # The longest range of the API.
STOPPED_ROWS = LONG_DAYS * PER_DAY
END = datetime(2026, 12, 29, tzinfo=UTC)
START = END - timedelta(days=DAYS)
LONG_START = END - timedelta(days=LONG_DAYS)
# Azure guarantees this for a disk of 32 GiB.
DISK_READS_PER_SECOND = 120

type Parameters = dict[str, Any]

_INSERT = """
    INSERT INTO measurements
    SELECT md5(device::text)::uuid, tick + 1,
           CASE device WHEN 0 THEN %(start)s::timestamptz ELSE at END,
           at + interval '1 second',
           round((21 + 2 * random())::numeric, 2), round((40 + 10 * random())::numeric, 2),
           round(420 + 900 * random()),
           CASE device WHEN 0 THEN 'stopped-clock'
                       ELSE 'sensor-' || lpad(device::text, 4, '0') END
    FROM (
        SELECT tick, device, %(start)s::timestamptz + tick * interval '10 seconds' AS at
        FROM generate_series(%(first)s::int, %(last)s::int) AS tick,
             generate_series(0, %(devices)s::int) AS device
        {order}
    ) AS rows
"""


def fill(owner: Connection) -> None:
    ticks, old_ticks = DAYS * PER_DAY, (LONG_DAYS - DAYS) * PER_DAY
    # With only 6 devices, neighbours in time would share a page. With 500 active devices
    # each is on its own page. Strides of 1,200 ticks do the same for any 1,000 rows.
    owner.execute(
        _INSERT.format(order="ORDER BY tick %% 1200, tick, device"),
        {"start": LONG_START, "first": 0, "last": old_ticks - 1, "devices": LONG_DEVICES},
    )
    for day in range(DAYS):
        owner.execute(
            # Without this, PostgreSQL may well insert one device after the other.
            _INSERT.format(order="ORDER BY tick, device"),
            {
                "start": LONG_START,
                "first": old_ticks + day * PER_DAY,
                "last": old_ticks + (day + 1) * PER_DAY - 1,
                "devices": DEVICES,
            },
        )
    expected = ticks * DEVICES + old_ticks * LONG_DEVICES + STOPPED_ROWS
    assert count(owner, "measurements") == expected
    for end in (END, END - timedelta(days=15)):
        assert pages_of_1000_rows(owner, end) > 950, "the rows are not stored as they arrive"

    # 90 days at the rate that ADR 004 measured: 234 alerts from 200 sensors in 8 hours.
    # Device 0 has 8 times as many, of both types. Each other device also has an offline
    # alert, from any time in the 90 days, that is still open: the most that can be open.
    owner.execute("""
        INSERT INTO alert_transitions
            (device_id, alert_type, episode, transition, close_reason, triggered_at, co2)
        SELECT CASE device WHEN 0 THEN 'many-alerts'
                           ELSE 'sensor-' || lpad(device::text, 4, '0') END,
               alert_type, episode, transition,
               CASE transition WHEN 'closed' THEN 'recovered' END, at,
               CASE alert_type WHEN 'co2_high' THEN 1100 END
        FROM (
            SELECT device, 'co2_high' AS alert_type, episode, transition,
                   %(end)s::timestamptz - (316 - episode) * interval '6 hours 50 minutes'
                       + device * interval '7 seconds'
                       + CASE transition WHEN 'closed' THEN interval '2 hours'
                              ELSE interval '0' END AS at
            FROM generate_series(1, %(devices)s) AS device,
                 generate_series(1, 315) AS episode,
                 unnest(ARRAY['opened', 'closed']) AS transition
            WHERE NOT (transition = 'closed' AND episode = 315)
            UNION ALL
            SELECT device, 'offline', 1, 'opened',
                   %(end)s::timestamptz - device * interval '4 hours'
            FROM generate_series(1, %(devices)s) AS device
            UNION ALL
            SELECT 0, alert_type, episode, transition,
                   %(end)s::timestamptz - (2521 - episode) * interval '51 minutes'
                       + CASE transition WHEN 'closed' THEN interval '20 minutes'
                              ELSE interval '0' END
                       -- So that no two rows of the device are neighbours.
                       + CASE alert_type WHEN 'offline' THEN interval '25 minutes'
                              ELSE interval '0' END
            FROM unnest(ARRAY['co2_high', 'offline']) AS alert_type,
                 generate_series(1, 2520) AS episode,
                 unnest(ARRAY['opened', 'closed']) AS transition
        ) AS rows
        ORDER BY at
    """, {"end": END, "devices": DEVICES})  # fmt: skip
    owner.execute(
        """
        INSERT INTO alert_devices
        SELECT 'sensor-' || lpad(device::text, 4, '0'), 'benchmark', device %% 16, true,
               %(end)s, md5(device::text)::uuid, 1, %(end)s, '{}', NULL,
               true, 315, true, 1
        FROM generate_series(1, %(devices)s) AS device
        """,
        {"end": END, "devices": DEVICES},
    )


def pages_of_1000_rows(connection: Connection, end: datetime) -> int:
    """On how many pages of the table a page of the history is stored."""
    [(pages,)] = connection.execute(
        "SELECT count(DISTINCT (ctid::text::point)[0]) FROM (SELECT ctid FROM measurements "
        "WHERE device_id = 'sensor-0001' AND measured_at < %s "
        "ORDER BY measured_at DESC LIMIT 1000) AS rows",
        [end],
    )
    return pages


def count(connection: Connection, table: str) -> int:
    [(rows,)] = connection.execute(f"SELECT count(*) FROM {table}")
    return rows


def vacuum(owner: Connection) -> None:
    """What autovacuum does after so many inserts."""
    for table in ("measurements", "alert_transitions", "alert_devices"):
        owner.execute(f"VACUUM (ANALYZE) {table}")


def title(text: str) -> None:
    print(f"\n## {text}\n", flush=True)


def report_sizes(connection: Connection) -> None:
    title("Size")
    rows = count(connection, "measurements")
    print(f"measurements: {rows:,} rows")
    print(f"alert_transitions: {count(connection, 'alert_transitions'):,} rows")
    for name, size in connection.execute("""
        SELECT relname, pg_relation_size(c.oid) FROM pg_class c
        WHERE relnamespace = 'telemetry'::regnamespace AND relkind IN ('r', 'i')
          AND relname ~ '^(measurements|alert_)' AND pg_relation_size(c.oid) > 0
        ORDER BY 2 DESC
    """):
        per_row = f", {size / rows:.1f} bytes per row" if "measure" in name else ""
        print(f"{name}: {size / 1e6:,.1f} MB{per_row}")
    [(size,)] = connection.execute("SELECT pg_database_size(current_database())")
    print(f"the whole database: {size / 1e9:.2f} GB")


# HTTP


@contextmanager
def api(jwks_url: str) -> Iterator[int]:
    """`python -m telemetry_api` in its own process. The log goes nowhere."""
    with socket.create_server(("127.0.0.1", 0)) as free:
        port = free.getsockname()[1]
    environ = os.environ | {
        "TELEMETRY_API_ISSUER": ISSUER,
        "TELEMETRY_API_AUDIENCE": AUDIENCE,
        "TELEMETRY_API_JWKS_URL": jwks_url,
    }
    command = [sys.executable, "-m", "telemetry_api", "--mode=emulator", f"--port={port}"]
    process = subprocess.Popen(command, env=environ, stderr=subprocess.DEVNULL)

    def ready() -> bool:
        try:
            return Client(port).get("/health/ready").status == 200
        except OSError:
            return False

    try:
        wait_until(ready, 30)
        yield port
    finally:
        process.terminate()
        process.wait(20)


def measure(
    port: int, token: str, targets: Callable[[int], str], clients: int, requests: int
) -> tuple[float, float, int]:
    """p50 and p95 in milliseconds, and the size of an answer."""

    def client(number: int) -> list[tuple[float, int]]:
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
        results = []
        for index in range(requests // clients):
            target = targets(number * 1000 + index)
            started = time.perf_counter()
            connection.request("GET", target, headers={"Authorization": f"Bearer {token}"})
            response = connection.getresponse()
            body = response.read()
            results.append(((time.perf_counter() - started) * 1000, len(body)))
            assert response.status == 200, body
        connection.close()
        return results

    with ThreadPoolExecutor(clients) as pool:
        results = [r for part in pool.map(client, range(clients)) for r in part]
    cuts = statistics.quantiles([milliseconds for milliseconds, _ in results], n=20)
    return cuts[9], cuts[18], max(size for _, size in results)


def report_latency(port: int, token: str) -> None:
    title("Latency in milliseconds")
    client = Client(port, token)

    def url(path: str, **parameters: Any) -> str:
        return f"/api/v1{path}?{urlencode(parameters)}"

    page = MAX_HISTORY_PAGE

    def history(device: int, days: int, limit: int, cursor: str | None = None) -> str:
        query = {"from": (END - timedelta(days=days)).isoformat(), "to": END.isoformat()}
        extra = {"cursor": cursor} if cursor else {}
        path = f"/devices/sensor-{device:04d}/measurements"
        return url(path, **query, limit=limit, **extra)

    def alerts(device: int, cursor: str | None = None) -> str:
        query = {"from": (END - timedelta(days=90)).isoformat(), "to": END.isoformat()}
        extra = {"cursor": cursor} if cursor else {}
        return url(f"/devices/sensor-{device:04d}/alerts", **query, **extra)

    def following(target: str) -> str:
        cursor = client.get(target).body["next_cursor"]
        assert cursor is not None
        return cursor

    second = [following(history(1 + n, LONG_DAYS, page)) for n in range(LONG_DEVICES)]
    # 23 days back.
    late = cursors.encode(
        cursors.MEASUREMENTS, (END - timedelta(days=23), 2**62, UUID(LAST_BOOT))
    )
    middle = cursors.encode(
        cursors.MEASUREMENTS, (LONG_START, STOPPED_ROWS // 2, UUID(LAST_BOOT))
    )
    stopped = history(1, LONG_DAYS, page).replace("sensor-0001", "stopped-clock")
    alert_page = [following(alerts(1 + n)) for n in range(LONG_DEVICES)]
    open_page = following(url("/alerts/open", limit=25))
    device_page = following(url("/devices", limit=250))

    def any_device(n: int) -> int:
        return n * 37 % DEVICES + 1

    def long(n: int) -> int:
        return n % LONG_DEVICES

    scenarios: list[tuple[str, int, Callable[[int], str]]] = [
        ("Devices: all", 150, lambda n: url("/devices")),
        ("Devices: page 2, 250", 150, lambda n: url("/devices", cursor=device_page)),
        ("History, 3 days", 100, lambda n: history(any_device(n), 3, page)),
        ("History, 31 days", 100, lambda n: history(long(n) + 1, LONG_DAYS, page)),
        (
            "History, 31 days: page 2",
            100,
            lambda n: history(long(n) + 1, LONG_DAYS, page, second[long(n)]),
        ),
        (
            "History, 31 days: 23 days back",
            100,
            lambda n: history(long(n) + 1, LONG_DAYS, page, late),
        ),
        ("Stopped clock: first page", 100, lambda n: stopped),
        ("Stopped clock: in the middle", 100, lambda n: f"{stopped}&cursor={middle}"),
        ("Open alerts: 100 of 1,000", 50, lambda n: url("/alerts/open")),
        (
            "Open alerts: page 2, 25",
            50,
            lambda n: url("/alerts/open", limit=25, cursor=open_page),
        ),
        ("Alert history, 90 days", 50, lambda n: alerts(any_device(n))),
        (
            "Alert history, 90 days: page 2",
            50,
            lambda n: alerts(long(n) + 1, alert_page[long(n)]),
        ),
    ]
    print("| Request | 1 client p50 | p95 | 10 clients p50 | p95 | Target | KB |")
    print("|---|---|---|---|---|---|---|")
    missed = []
    for name, target, targets in scenarios:
        measure(port, token, targets, 5, 50)  # Fill the caches.
        one = measure(port, token, targets, 1, 200)
        ten = measure(port, token, targets, 10, 500)
        if ten[1] > target:
            missed.append(name)
        print(
            f"| {name} | {one[0]:.1f} | {one[1]:.1f} | {ten[0]:.1f} | {ten[1]:.1f} "
            f"| {target} | {ten[2] / 1000:.0f} |",
            flush=True,
        )
    print(f"\nTargets missed: {', '.join(missed) or 'none'}")


# Plans


def explain(connection: Connection, name: str, query: str, parameters: Parameters) -> None:
    rows = connection.execute(f"EXPLAIN (ANALYZE, BUFFERS) {query}", parameters).fetchall()
    print(f"### {name}\n\n```")
    print("\n".join(row[0] for row in rows))
    print("```\n", flush=True)


def of_device(days_back: float = 0, device: str = "sensor-0001") -> Parameters:
    return {
        "device_id": device,
        "start": LONG_START,
        "end": END - timedelta(days=days_back),
        "rows": MAX_HISTORY_PAGE + 1,
    }


LAST_BOOT = "ffffffff-ffff-ffff-ffff-ffffffffffff"
# In the middle of the rows of the device whose clock stands still.
IN_THE_MIDDLE = {
    "measured_at": LONG_START,
    "sequence_number": STOPPED_ROWS // 2,
    "boot_id": LAST_BOOT,
}
ALERTS = of_device() | {
    "start": END - timedelta(days=90),
    "rows": MAX_ALERTS_PAGE + 1,
}
MANY_ALERTS = ALERTS | {"device_id": "many-alerts"}
AFTER_ALERT = {"opened_at": END - timedelta(days=30), "id": 2**62}
STOPPED = of_device(device="stopped-clock")
type Statements = list[tuple[str, Parameters]]


def later_page(parameters: Parameters, position: Parameters) -> Statements:
    """What queries.measurements() runs. The second one only if the first gives too few."""
    older = parameters | {"end": position["measured_at"]}
    return [
        (queries.MEASUREMENTS_SAME_TIME, parameters | position),
        (queries.MEASUREMENTS, older),
    ]


def report_plans(connection: Connection) -> None:
    title("Query plans, with warm caches")
    position = {
        "measured_at": END - timedelta(days=15),
        "sequence_number": 2**62,
        "boot_id": LAST_BOOT,
    }
    same_time, older = later_page(of_device(), position)
    for name, query, parameters in (
        ("Refresh: the devices", queries.DEVICES, {}),
        ("Refresh: the open alerts", queries.OPEN_ALERTS, {}),
        ("History, first page", queries.MEASUREMENTS, of_device()),
        ("History, later page: the time of the cursor", *same_time),
        ("History, later page: older rows", *older),
        ("Alert history, first page", queries.ALERTS, ALERTS),
        ("Alert history, later page", queries.ALERTS_AFTER, ALERTS | AFTER_ALERT),
    ):
        connection.execute(query, parameters)
        explain(connection, name, query, parameters)


ONE_COMPARISON = queries.MEASUREMENTS.replace(
    "ORDER BY",
    "AND (measured_at, sequence_number, boot_id) "
    "< (%(measured_at)s, %(sequence_number)s, %(boot_id)s) ORDER BY",
)


def report_stopped_clock(connection: Connection) -> None:
    title("A device whose clock stands still for 31 days")
    print(f"{STOPPED_ROWS:,} rows with the same measured_at.\n")
    connection.execute(queries.MEASUREMENTS, STOPPED)
    explain(connection, "First page", queries.MEASUREMENTS, STOPPED)
    # This page is full, so the query for older rows does not run.
    explain(connection, "A page in the middle", *later_page(STOPPED, IN_THE_MIDDLE)[0])
    rejected = "Rejected: a page in the middle, with one comparison of all three columns"
    explain(connection, rejected, ONE_COMPARISON, STOPPED | IN_THE_MIDDLE)


FROM_ALERT_DEVICES = """
    SELECT d.device_id, d.monitored, d.last_seen_at, latest.*
    FROM alert_devices d
    LEFT JOIN LATERAL (
        SELECT measured_at, enqueued_at, temperature, humidity, co2 FROM measurements m
        WHERE m.device_id = d.device_id
        ORDER BY m.measured_at DESC, m.sequence_number DESC LIMIT 1
    ) AS latest ON true
    ORDER BY d.device_id
"""


def report_device_lists(owner: Connection, connection: Connection) -> None:
    title("The list of devices: what each source alone would miss")

    def show(when: str) -> None:
        listed = {row["device_id"] for row in queries.lists(connection).devices}
        known = {row[0] for row in owner.execute("SELECT device_id FROM alert_devices")}
        print(
            f"{when}: alert_devices alone misses {len(listed - known)} devices with data, "
            f"and measurements alone misses {len(known - listed)} that alerting knows"
        )

    show("All devices, seen by both consumers")
    # The two known causes, made on purpose: this shows that the difference is found, not
    # how often it happens.
    owner.execute("""
        INSERT INTO measurements
        SELECT md5(n::text)::uuid, 1, now(), now(), 21, 45, 600, 'only-replayed-' || n
        FROM generate_series(1, 3) AS n
    """)
    owner.execute("""
        INSERT INTO alert_devices
        SELECT 'only-alerting-' || n, 'benchmark', '0', true, now(), md5(n::text)::uuid, 1,
               now(), '{}', NULL, false, 0, false, 0
        FROM generate_series(1, 2) AS n
    """)
    show("With 3 devices known only from a replay, and 2 without stored measurements")
    print()
    connection.execute(FROM_ALERT_DEVICES)
    explain(connection, "Rejected: only alert_devices", FROM_ALERT_DEVICES, {})


def report_refresh() -> None:
    title("Refresh of the lists, with warm caches")
    settings = database_settings(IdentityMode.EMULATOR, DatabaseRole.API, {})
    times = []
    for _ in range(50):
        started = time.perf_counter()
        lists = read_lists(settings)
        times.append((time.perf_counter() - started) * 1000)
    cuts = statistics.quantiles(times, n=20)
    print(f"{len(lists.devices)} devices and {len(lists.open_alerts):,} open alerts, ", end="")
    print("with a new connection each time: ", end="")
    print(f"p50 {cuts[9]:.0f} ms, p95 {cuts[18]:.0f} ms")


# Cold caches


COLD = "telemetry-benchmark-cold"
# Forgets the operating system's cache of every file, and then starts PostgreSQL.
COLD_START = """
    find /var/lib/postgresql -type f -print0 |
        xargs -0 -P 8 -I {} dd if={} iflag=nocache count=0 status=none
    exec docker-entrypoint.sh postgres
"""


def docker(*arguments: str) -> str:
    done = subprocess.run(["docker", *arguments], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    return done.stdout.strip()


@contextmanager
def slow_disk() -> Iterator[Callable[[], None]]:
    """The same data in a second container that may read 120 times per second.

    Gives a function that restarts it with empty caches. The database of `make up` is
    stopped in the meantime.
    """
    source = docker("exec", CONTAINER, "df", "--output=source", "/var/lib/postgresql")
    disk = source.split()[-1].rstrip("0123456789")
    image = docker("inspect", CONTAINER, "--format", "{{.Config.Image}}")
    docker("stop", CONTAINER)

    def restart() -> None:
        subprocess.run(["docker", "rm", "--force", COLD], capture_output=True)
        limit = f"--device-read-iops={disk}:{DISK_READS_PER_SECOND}"
        docker(
            *("run", "--detach", "--name", COLD, "--volumes-from", CONTAINER, limit),
            *("--env", "PGPORT=15432", "--publish", "127.0.0.1:15432:15432"),
            *("--entrypoint", "bash", image, "-c", COLD_START),
        )
        ready = ["docker", "exec", COLD, "pg_isready", "--quiet", "--host", "127.0.0.1"]
        wait_until(lambda: subprocess.run(ready, capture_output=True).returncode == 0, 120)

    try:
        yield restart
    finally:
        subprocess.run(["docker", "rm", "--force", COLD], capture_output=True)
        docker("start", CONTAINER)


def explain_reads(connection: Connection, query: str, parameters: Parameters) -> int:
    """Pages read from the disk, also those that planning needs."""
    [(plan,)] = connection.execute(
        f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {query}", parameters
    )
    blocks = "Shared Read Blocks"
    return plan[0]["Plan"][blocks] + plan[0]["Planning"][blocks]


def report_cold() -> None:
    """Every endpoint, each with its worst case."""
    title(f"Cold caches, on a disk that is limited to {DISK_READS_PER_SECOND} reads per second")
    settings = database_settings(IdentityMode.EMULATOR, DatabaseRole.API, {})
    after_15_days = {
        "measured_at": END - timedelta(days=15),
        "sequence_number": 2**62,
        "boot_id": LAST_BOOT,
    }
    history, alerts = "/devices/{id}/measurements", "/devices/{id}/alerts"
    exists = (queries._DEVICE_EXISTS, {"device_id": "many-alerts"})
    # After all of its alerts, which are closed.
    empty = MANY_ALERTS | {"start": END, "end": END + timedelta(days=90)}
    middle = END - timedelta(days=45)
    minute = MANY_ALERTS | {"start": middle, "end": middle + timedelta(minutes=1)}
    open_long = ALERTS | {"device_id": "sensor-0500"}
    open_long |= {"start": END - timedelta(hours=1)}
    lists = [(queries.DEVICES, {}), (queries.OPEN_ALERTS, {})]
    cases: list[tuple[str, str, Statements, float]] = [
        ("/devices", "From memory", [], 2),
        ("/alerts/open", "From memory", [], 2),
        ("Refresh of both", "500 devices, 1,000 open alerts", lists, 60),
        (history, "15 days back", [(queries.MEASUREMENTS, of_device(15))], 2),
        (history, "A later page", later_page(of_device(), after_15_days), 2),
        (history, "Stopped clock", [(queries.MEASUREMENTS, STOPPED)], 2),
        (history, "Stopped clock, middle", later_page(STOPPED, IN_THE_MIDDLE)[:1], 2),
        (alerts, "Full page, one type", [(queries.ALERTS, ALERTS)], 2),
        (alerts, "Full page, both types", [(queries.ALERTS, MANY_ALERTS)], 2),
        (alerts, "Full, later page", [(queries.ALERTS_AFTER, MANY_ALERTS | AFTER_ALERT)], 2),
        (alerts, "Empty, 5,040 older closed", [(queries.ALERTS, empty), exists], 2),
        (alerts, "One minute, 45 days back", [(queries.ALERTS, minute), exists], 2),
        (alerts, "Open since 83 days", [(queries.ALERTS, open_long)], 2),
    ]
    print("Each line after a restart, with empty caches. The time includes connecting.\n")
    print("| Endpoint | Worst case | Reads | At 120 per second | Measured | Limit | |")
    print("|---|---|---|---|---|---|---|")
    with slow_disk() as restart:
        for endpoint, name, statements, limit in cases:
            if not statements:  # report_cold_requests() measures the time.
                print(f"| `{endpoint}` | {name} | 0 | 0.0 s | see below | {limit} s | pass |")
                continue
            restart()
            started = time.monotonic()
            with connect(settings, statement_timeout_seconds=60) as connection:
                pages = sum(explain_reads(connection, *item) for item in statements)
            seconds = time.monotonic() - started
            calculated = pages / DISK_READS_PER_SECOND
            verdict = "pass" if max(calculated, seconds) < limit else "**FAIL**"
            print(
                f"| `{endpoint}` | {name} | {pages:,} | {calculated:.1f} s "
                f"| {seconds:.1f} s | {limit} s | {verdict} |",
                flush=True,
            )
        report_cold_requests(restart)


def report_cold_requests(restart: Callable[[], None]) -> None:
    """The API keeps running while the database restarts, as in Azure."""

    def between(start: datetime, end: datetime, **more: Any) -> str:
        return urlencode({"from": start.isoformat(), "to": end.isoformat(), **more})

    month = between(LONG_START, END - timedelta(days=15))
    quarter = between(END - timedelta(days=90), END)
    paths = [
        "/devices",
        f"/devices/sensor-0001/measurements?{month}",
        f"/devices/stopped-clock/measurements?{between(LONG_START, END)}",
        f"/devices/many-alerts/alerts?{quarter}",
        "/alerts/open",
        "/alerts/open?limit=1000",
    ]
    print("\nThe first HTTP request after such a restart, while the API also refreshes its")
    print("lists. Statements are canceled after 3 s.\n")
    print("| Request | Status | Time |\n|---|---|---|")
    key = Key()
    with jwks_server([key]) as url:
        restart()
        with api(url) as port:
            client = Client(port, key.token(exp=int(time.time()) + 3600))
            for path in paths:
                restart()
                started = time.monotonic()
                status = client.get(f"/api/v1{path}").status
                seconds = time.monotonic() - started
                print(f"| `{path.split('?')[0]}` | {status} | {seconds:.1f} s |", flush=True)


def main() -> None:
    settings = database_settings(IdentityMode.EMULATOR, DatabaseRole.MIGRATOR, {})
    with connect(settings, statement_timeout_seconds=1800) as owner:
        if count(owner, "measurements") or count(owner, "alert_devices"):
            sys.exit("the database is not empty: run `make down` and `make up` first")
        started = time.monotonic()
        fill(owner)
        print(f"filled in {time.monotonic() - started:.0f} s", flush=True)
        vacuum(owner)
        print(f"and vacuumed after {time.monotonic() - started:.0f} s", flush=True)
        report_sizes(owner)
        key = Key()
        with jwks_server([key]) as url, api(url) as port:
            report_latency(port, key.token(exp=int(time.time()) + 3600))
        report_refresh()
        with connect_as(DatabaseRole.API) as connection:
            report_plans(connection)
            report_stopped_clock(connection)
            report_device_lists(owner, connection)
    report_cold()


if __name__ == "__main__":
    main()
