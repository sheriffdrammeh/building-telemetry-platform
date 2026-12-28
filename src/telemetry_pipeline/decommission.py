"""Stop monitoring a device that was removed.

    uv run python -m telemetry_pipeline.decommission --mode emulator --device sensor-0042

Closes the open alerts of the device, with the reason "decommissioned". Nothing is
deleted. If the device sends a valid message again, it is monitored again.
"""

import argparse
import json
import os
import sys
from collections.abc import Sequence

import psycopg

from telemetry_pipeline import alert_rules
from telemetry_pipeline.alert_store import lock_devices, save
from telemetry_pipeline.database import Connection, connect
from telemetry_pipeline.identity import IdentityMode
from telemetry_pipeline.migrate import MigrationError, require_current_schema
from telemetry_pipeline.settings import DatabaseRole, SettingsError, database_settings


class DecommissionError(Exception):
    """The device cannot be decommissioned."""


def decommission(connection: Connection, device_id: str) -> list[str]:
    """Return the types of the alerts that were closed."""
    with connection.transaction():
        # Waits for a batch that is changing the device, and makes later ones wait.
        state = lock_devices(connection, "device_id = %s", [device_id]).get(device_id)
        if state is None or not state.monitored:
            raise DecommissionError(f"{device_id} is not monitored")
        row = connection.execute(
            "SELECT watched_until FROM alert_partitions "
            "WHERE (event_hub, partition_id) = (%s, %s)",
            [state.event_hub, state.partition_id],
        ).fetchone()
        # Broker time, like last_seen_at. A late message would start the monitoring again.
        now = row and row[0]
        if now is None or now - state.last_seen_at <= alert_rules.MAX_LATENESS:
            raise DecommissionError(
                f"{device_id} has not been silent for "
                f"{alert_rules.MAX_LATENESS.seconds // 60} minutes, as far as the "
                "alerting consumer knows. Switch it off and try again later."
            )
        transitions = alert_rules.decommission(state, now)
        save(connection, [state], transitions)
    return [transition.alert_type for transition in transitions]


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="telemetry_pipeline.decommission",
        description="Close the alerts of a removed device and stop monitoring it.",
        allow_abbrev=False,
    )
    parser.add_argument(
        "--mode", type=IdentityMode, choices=list(IdentityMode), required=True
    )
    parser.add_argument("--device", metavar="ID", required=True)
    args = parser.parse_args(argv)
    try:
        settings = database_settings(args.mode, DatabaseRole.ALERTING, os.environ)
        with connect(settings) as connection:
            require_current_schema(connection)
            closed = decommission(connection, args.device)
    except (SettingsError, MigrationError, DecommissionError, psycopg.Error) as exc:
        sys.exit(f"decommission: {exc}")
    print(json.dumps({"device": args.device, "closed_alerts": closed}))


if __name__ == "__main__":
    main()
