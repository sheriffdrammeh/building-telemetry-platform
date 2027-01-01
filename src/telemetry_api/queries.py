"""The SQL of the API. Each query for a request takes the Access that authorize() returned.

They fetch one row more than the page, which shows whether there is another page. Lists of
rows are ordered by a unique key, and a page starts strictly after the last one, so that no
row comes twice.
"""

from datetime import datetime
from typing import Any

from psycopg.rows import dict_row

from telemetry_api.authorization import Access
from telemetry_api.cached_lists import Snapshot
from telemetry_api.cursors import AlertPosition, MeasurementPosition
from telemetry_pipeline.database import Connection

type Row = dict[str, Any]

# measurements is the source of the values, so it also decides which devices exist. The
# recursion jumps from one device_id to the next in the index, instead of reading every
# entry as DISTINCT would. alert_devices belongs to the alerting consumer, and a device
# that it does not know is listed all the same.
DEVICES = """
    WITH RECURSIVE known (device_id) AS (
        (SELECT device_id FROM measurements ORDER BY device_id LIMIT 1)
        UNION ALL
        SELECT (
            SELECT m.device_id FROM measurements m
            WHERE m.device_id > known.device_id ORDER BY m.device_id LIMIT 1
        )
        FROM known WHERE known.device_id IS NOT NULL
    )
    SELECT device_id, state.monitored, state.last_seen_at, latest.*
    FROM known
    CROSS JOIN LATERAL (
        SELECT measured_at, enqueued_at, temperature, humidity, co2 FROM measurements m
        WHERE m.device_id = known.device_id
        ORDER BY m.measured_at DESC, m.sequence_number DESC LIMIT 1
    ) AS latest
    LEFT JOIN alert_devices AS state USING (device_id)
    ORDER BY device_id
"""

# The index (device_id, measured_at, sequence_number) gives the order. Only rows of several
# boots with the same time and number are left to sort.
_MEASUREMENTS = """
    SELECT measured_at, enqueued_at, temperature, humidity, co2, sequence_number, boot_id
    FROM measurements
    WHERE device_id = %(device_id)s
      AND measured_at >= %(start)s AND measured_at < %(end)s {after}
    ORDER BY measured_at DESC, sequence_number DESC, boot_id DESC
    LIMIT %(rows)s
"""
MEASUREMENTS = _MEASUREMENTS.format(after="")
# The rest of the rows with the same time as the cursor. Together with the older rows in
# one comparison, (measured_at, ...) < (...), PostgreSQL expects almost no rows if a clock
# stood still, and then reads and sorts all of them for each page. See ADR 005.
MEASUREMENTS_SAME_TIME = _MEASUREMENTS.format(
    after="AND measured_at = %(measured_at)s "
    "AND (sequence_number, boot_id) < (%(sequence_number)s, %(boot_id)s)"
)

# From the current state, not by searching the whole history for alerts without an end.
# Retention keeps the row "opened" for as long as the alert is open.
OPEN_ALERTS = """
    SELECT opened.id, opened.device_id, opened.alert_type,
           opened.triggered_at AS opened_at, opened.condition_since, opened.co2,
           NULL::timestamptz AS closed_at, NULL::text AS close_reason
    FROM alert_devices AS state
    CROSS JOIN LATERAL (VALUES
        ('co2_high', state.co2_open, state.co2_episode),
        ('offline', state.offline_open, state.offline_episode)
    ) AS alert (alert_type, is_open, episode)
    JOIN alert_transitions AS opened
      ON (opened.device_id, opened.alert_type, opened.episode, opened.transition)
       = (state.device_id, alert.alert_type, alert.episode, 'opened')
    WHERE alert.is_open
    ORDER BY opened.triggered_at DESC, opened.id DESC
"""

# Every alert that was open at some time in the range, also if it began before it. The
# episodes of one device and type follow each other and never overlap. So of those that began
# before the range, only the last one of each type can reach into it, and the older ones are
# not read. The inner LIMIT leaves room for these two, and comes before the join, so that a
# page only looks up the end of the alerts that it can contain.
_OPENED = """
    SELECT id, device_id, alert_type, episode, triggered_at, condition_since, co2
    FROM alert_transitions
    WHERE device_id = %(device_id)s AND alert_type = kind.alert_type
      AND transition = 'opened'
"""
_ALERTS = f"""
    SELECT opened.id, opened.device_id, opened.alert_type,
           opened.triggered_at AS opened_at, opened.condition_since, opened.co2,
           closed.triggered_at AS closed_at, closed.close_reason
    FROM (
        SELECT candidate.* FROM (VALUES ('co2_high'), ('offline')) AS kind (alert_type)
        CROSS JOIN LATERAL (
            (
                {_OPENED}
                  AND triggered_at >= %(start)s AND triggered_at < %(end)s {{after_opened}}
                ORDER BY triggered_at DESC, id DESC LIMIT %(rows)s
            )
            UNION ALL
            (
                {_OPENED} AND triggered_at < %(start)s
                ORDER BY triggered_at DESC, id DESC LIMIT 1
            )
        ) AS candidate
        ORDER BY triggered_at DESC, id DESC LIMIT %(rows)s + 2
    ) AS opened
    LEFT JOIN alert_transitions AS closed
      ON (closed.device_id, closed.alert_type, closed.episode, closed.transition)
       = (opened.device_id, opened.alert_type, opened.episode, 'closed')
    WHERE (opened.triggered_at >= %(start)s
           OR closed.triggered_at IS NULL OR closed.triggered_at > %(start)s) {{after}}
    ORDER BY opened.triggered_at DESC, opened.id DESC
    LIMIT %(rows)s
"""
ALERTS = _ALERTS.format(after_opened="", after="")
ALERTS_AFTER = _ALERTS.format(
    after_opened="AND (triggered_at, id) < (%(opened_at)s, %(id)s)",
    after="AND (opened.triggered_at, opened.id) < (%(opened_at)s, %(id)s)",
)

_DEVICE_EXISTS = """
    SELECT EXISTS (SELECT FROM measurements WHERE device_id = %(device_id)s)
        OR EXISTS (SELECT FROM alert_devices WHERE device_id = %(device_id)s)
"""


def _fetch(connection: Connection, query: str, parameters: Row) -> list[Row]:
    with connection.cursor(row_factory=dict_row) as cursor:
        return cursor.execute(query, parameters).fetchall()


def lists(connection: Connection) -> Snapshot:
    """What is kept in memory, for every device. authorize() applies to each request."""
    # Before the queries, so that it never claims to be newer than it is.
    [(as_of,)] = connection.execute("SELECT now()")
    return Snapshot(
        as_of,
        devices=_fetch(connection, DEVICES, {}),
        open_alerts=_fetch(connection, OPEN_ALERTS, {}),
    )


def measurements(
    connection: Connection,
    access: Access,
    start: datetime,
    end: datetime,
    after: MeasurementPosition | None,
    rows: int,
) -> list[Row]:
    parameters = {
        "device_id": access.device_id,
        "start": start,
        "end": end,
        "rows": rows,
    }
    if after is None:
        return _fetch(connection, MEASUREMENTS, parameters)
    names = ("measured_at", "sequence_number", "boot_id")
    position = dict(zip(names, after, strict=True))
    found = _fetch(connection, MEASUREMENTS_SAME_TIME, parameters | position)
    if len(found) < rows:
        # Never beyond the requested end, whatever the cursor says.
        older = {"end": min(end, after[0]), "rows": rows - len(found)}
        found += _fetch(connection, MEASUREMENTS, parameters | older)
    return found


def alerts(
    connection: Connection,
    access: Access,
    start: datetime,
    end: datetime,
    after: AlertPosition | None,
    rows: int,
) -> list[Row]:
    parameters = {
        "device_id": access.device_id,
        "start": start,
        "end": end,
        "rows": rows,
    }
    if after is None:
        return _fetch(connection, ALERTS, parameters)
    position = dict(zip(("opened_at", "id"), after, strict=True))
    return _fetch(connection, ALERTS_AFTER, parameters | position)


def device_exists(connection: Connection, access: Access) -> bool:
    row = connection.execute(
        _DEVICE_EXISTS, {"device_id": access.device_id}
    ).fetchone()
    return bool(row and row[0])
