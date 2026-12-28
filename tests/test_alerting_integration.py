"""The alerting consumer against the local containers. Requires `make up`.

Some tests stop PostgreSQL or freeze the Event Hubs emulator, and always start it again.
Every test empties the alert tables first, because the simulator reuses its device ids.

Waiting 20 minutes for silence is not possible here, so the consumer runs with shorter
offline limits. They exist only in the launcher below. The rules for CO2 are not changed:
they use measured_at, which does not depend on how fast the messages are sent.
"""

import json
import random
import signal
import statistics
import subprocess
import sys
import time
import uuid
from collections import Counter, defaultdict
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from azure.eventhub.extensions.checkpointstoreblob import BlobCheckpointStore
from azure.storage.blob import ContainerClient
from database_access import connect_as, docker, start_postgres
from test_pipeline_integration import (
    Checkpoints,
    heartbeats_during,
    kill,
    python,
    running_consumer,
    send,
    wait_for,
)

from telemetry_pipeline import alert_rules
from telemetry_pipeline.database import Connection
from telemetry_pipeline.settings import (
    ALERTING_CONSUMER_GROUP,
    AZURITE_CONNECTION_STRING,
    DatabaseRole,
    checkpoint_container,
)
from telemetry_sim.faults import Count, Fault
from telemetry_sim.output import write_jsonl
from telemetry_sim.scenarios import Episode, Scenario
from telemetry_sim.simulator import RunResult, run

pytestmark = pytest.mark.integration

EMULATOR = "telemetry-platform-eventhubs-emulator-1"
OFFLINE_AFTER = 20.0



def launcher(offline_after: float, interruption: float, question: float) -> str:
    """The alerting command line with shorter limits, set here and nowhere else."""
    return f"""
from datetime import timedelta
from telemetry_pipeline import alert_rules, alerting, consumer, offline
consumer.LOAD_BALANCING_SECONDS = 2.0
alert_rules.OFFLINE_AFTER = timedelta(seconds={offline_after})
alert_rules.MAX_INTERRUPTION = timedelta(seconds={interruption})
offline.QUESTION_SECONDS = {question}
alerting.main()
"""


# One consumer needs about 7 seconds to ask about all 16 partitions once.
LAUNCHER = launcher(OFFLINE_AFTER, interruption=18, question=10)
# Only the 20 minutes are shorter. For the latency that production would have.
PRODUCTION_LAUNCHER = f"""
from datetime import timedelta
from telemetry_pipeline import alert_rules, alerting
alert_rules.OFFLINE_AFTER = timedelta(seconds={OFFLINE_AFTER})
alerting.main()
"""
# A Saturday evening, when few rooms are occupied.
SIMULATION_START = datetime(2026, 12, 19, 22, 0, tzinfo=UTC)
SIMULATION_SECONDS = 5400
SIMULATION_END = SIMULATION_START + timedelta(seconds=SIMULATION_SECONDS)
OPENED_AND_CLOSED = ["opened", "closed"]


@pytest.fixture(scope="module")
def checkpoints() -> Iterator[Checkpoints]:
    name = checkpoint_container(ALERTING_CONSUMER_GROUP)
    connection = AZURITE_CONNECTION_STRING
    with (
        ContainerClient.from_connection_string(connection, name) as container,
        BlobCheckpointStore.from_connection_string(connection, name) as store,
    ):
        yield Checkpoints(store, container)


@pytest.fixture(autouse=True)
def start_empty(checkpoints: Checkpoints) -> None:
    checkpoints.clear()
    checkpoints.move_to_end(ALERTING_CONSUMER_GROUP)
    # The alerting role may not do this. The owner of the schema can.
    with connect_as(DatabaseRole.MIGRATOR) as connection:
        connection.execute("TRUNCATE alert_transitions, alert_devices, alert_partitions")


@pytest.fixture
def database() -> Iterator[Connection]:
    with connect_as(DatabaseRole.MIGRATOR) as connection:
        yield connection


def transitions(database: Connection) -> list[dict[str, Any]]:
    cursor = database.execute("SELECT * FROM alert_transitions ORDER BY id")
    assert cursor.description is not None
    columns = [column.name for column in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor]


def by_alert(rows: list[dict[str, Any]]) -> dict[tuple[str, str], list[str]]:
    result = defaultdict(list)
    for row in rows:
        result[row["device_id"], row["alert_type"]].append(row["transition"])
    return dict(result)


def new_device() -> str:
    return f"device-{uuid.uuid4().hex[:12]}"


class Device:
    """A device of the test's own, with one boot."""

    def __init__(self, directory: Path) -> None:
        self.device_id = new_device()
        self.boot_id = str(uuid.uuid4())
        self.sent = 0
        self._path = directory / f"{self.device_id}.jsonl"

    def send(self, count: int = 1, co2: int = 600) -> None:
        """Messages that were measured 10 seconds apart, sent all at once."""
        start = datetime(2026, 12, 28, 8, 0, tzinfo=UTC)
        with self._path.open("w") as file:
            for _ in range(count):
                self.sent += 1
                measured_at = (start + timedelta(seconds=10 * self.sent)).isoformat()
                payload = {
                    "schema_version": 1,
                    "device_id": self.device_id,
                    "boot_id": self.boot_id,
                    "sequence_number": self.sent,
                    "measured_at": measured_at,
                    "measurements": {"temperature": 21.0, "humidity": 45.0, "co2": co2},
                }
                line = {
                    "authenticated_device_id": self.device_id,
                    "payload": json.dumps(payload),
                    "sent_at": measured_at,
                }
                file.write(json.dumps(line) + "\n")
        send(self._path)

    def state(self, database: Connection) -> tuple[Any, ...] | None:
        return database.execute(
            "SELECT sequence_number, offline_open, last_seen_at FROM alert_devices "
            "WHERE device_id = %s",
            [self.device_id],
        ).fetchone()

    def wait_until_applied(self, database: Connection, timeout: float = 60) -> None:
        def applied() -> bool:
            state = self.state(database)
            return state is not None and state[0] == self.sent

        wait_for("every message is applied", applied, timeout)


def latencies(rows: list[dict[str, Any]]) -> dict[str, list[float]]:
    """Seconds from the trigger, on the broker's clock, to the row in the database.

    The two containers share the clock of one machine, so they can be compared here.
    """
    result = defaultdict(list)
    for row in rows:
        seconds = (row["recorded_at"] - row["triggered_at"]).total_seconds()
        result[f"{row['alert_type']} {row['transition']}"].append(seconds)
    return dict(result)


def report(values: dict[str, list[float]]) -> None:
    for name, seconds in sorted(values.items()):
        print(
            f"latency {name}: n={len(seconds)} median={statistics.median(seconds):.2f} s "
            f"max={max(seconds):.2f} s"
        )


def test_the_launcher_changes_no_other_process():
    assert timedelta(minutes=20) == alert_rules.OFFLINE_AFTER


# End to end


def is_normal(result: RunResult) -> bool:
    """Whether the answer key is complete: no high value outside its episodes, and no
    offline episode that a delayed message has made much shorter."""
    high = {e.device_id: e for e in result.episodes if e.scenario is Scenario.HIGH_CO2}
    for line in result.lines:
        episode = high.get(line.authenticated_device_id)
        if episode and episode.start <= line.sent_at <= episode.end + timedelta(minutes=15):
            continue
        if line.injected_fault is Fault.OUT_OF_RANGE:
            continue
        if json.loads(line.payload)["measurements"]["co2"] > 1000:
            return False
    offline = [e for e in result.episodes if e.scenario is Scenario.OFFLINE]
    return all(e.end - e.start >= timedelta(minutes=44) for e in offline)


def simulate() -> RunResult:
    while True:
        seed = random.randrange(1_000_000)
        result = run(
            sensors=20,
            seed=seed,
            duration=SIMULATION_SECONDS,
            start=SIMULATION_START,
            faults={
                Fault.REBOOT: Count(10),
                Fault.DUPLICATE: Count(100),
                Fault.OUT_OF_ORDER: Count(100),
                Fault.DELAYED: Count(100),
                Fault.OUT_OF_RANGE: Count(50),
                Fault.SPOOFED_IDENTITY: Count(50),
            },
            scenarios={Scenario.OFFLINE: 4, Scenario.HIGH_CO2: 4},
        )
        if is_normal(result):
            print(f"simulator seed {seed}")
            return result


def partitions_per_owner(checkpoints: Checkpoints) -> list[int]:
    """Released partitions have an empty owner."""
    blobs = checkpoints._container.list_blobs(include=["metadata"])
    owners = [blob.metadata["ownerid"] for blob in blobs if "/ownership/" in blob.name]
    return sorted(Counter(owner for owner in owners if owner).values())


def test_end_to_end_matches_the_answer_key(checkpoints, database, tmp_path):
    """Two consumers, 45 times faster than real time.

    20 minutes of silence are 27 seconds, and a delay of 15 minutes is 20 seconds.
    """
    speed = 45
    script = launcher(20 * 60 / speed, interruption=20, question=6)
    result = simulate()
    # Without the late messages that come after all sensors have stopped: the sensors
    # that sent none of them would rightly be reported while the others trickle in.
    lines = [line for line in result.lines if line.sent_at < SIMULATION_END]
    path = tmp_path / "messages.jsonl"
    with path.open("w") as file:
        write_jsonl(lines, file)
    expected = {
        (episode.device_id, episode.scenario.value): OPENED_AND_CLOSED
        for episode in result.episodes
    }
    assert len(expected) == 8

    with (
        running_consumer(script=script) as first,
        running_consumer(script=script) as second,
    ):
        # Silence only counts while it is watched, so nothing may be missed at the start.
        wait_for(
            "both consumers have their partitions",
            lambda: partitions_per_owner(checkpoints) == [8, 8],
        )
        sender = subprocess.run(
            [
                *(sys.executable, "-m", "telemetry_pipeline.sender"),
                *("--input", path, "--speed", str(speed)),
            ],
            capture_output=True,
            text=True,
            timeout=180,
        )
        assert sender.returncode == 0, sender.stderr
        # Every sensor is silent from now on, and would be reported after 27 seconds.
        deadline = time.monotonic() + 15
        while by_alert(transitions(database)) != expected and time.monotonic() < deadline:
            time.sleep(0.5)
        applied = 0
        for process in (first, second):
            process.send_signal(signal.SIGTERM)
        for process in (first, second):
            output, errors = process.communicate(timeout=60)
            assert process.returncode == 0, errors
            print(output.strip(), errors)
            applied += json.loads(output)["applied"]

    rows = transitions(database)
    assert by_alert(rows) == expected  # And nothing else was raised.
    episodes: dict[tuple[str, str], Episode] = {
        (item.device_id, item.scenario.value): item for item in result.episodes
    }
    for row in rows:
        episode = episodes[row["device_id"], row["alert_type"]]
        if row["alert_type"] == "co2_high" and row["transition"] == "opened":
            late = row["condition_since"] - episode.start
            assert timedelta(0) <= late <= timedelta(minutes=1)
            held = row["measured_at"] - row["condition_since"]
            assert timedelta(minutes=10) <= held <= timedelta(minutes=12)
    # The consumers were stopped once the alerts were there. A third one applies the last
    # messages. Each event was applied once, by whichever consumer.
    with running_consumer("--stop-after-idle", 1, script=script) as process:
        output, errors = process.communicate(timeout=90)
        assert process.returncode == 0, errors
    assert applied + json.loads(output)["applied"] == len(lines)
    values = latencies(rows)
    report(values)
    assert max(max(seconds) for seconds in values.values()) < 60


# Silence


def test_co2_latency_with_the_intervals_of_production(database, tmp_path):
    devices = [Device(tmp_path) for _ in range(8)]
    with running_consumer(script=PRODUCTION_LAUNCHER):
        devices[0].send()  # The consumer is running before the measurement starts.
        devices[0].wait_until_applied(database)
        for device in devices[1:]:
            device.send(80, co2=1500)
            time.sleep(1)

        def opened() -> list[dict[str, Any]]:
            return [x for x in transitions(database) if x["alert_type"] == "co2_high"]

        wait_for("every alert is opened", lambda: len(opened()) == 7, 60)
        values = latencies(opened())
    report(values)
    assert max(values["co2_high opened"]) < 60


def test_quiet_partition_still_reports_its_device(database, tmp_path):
    """No other event moves the time forward. With the intervals of production."""
    device = Device(tmp_path)
    with running_consumer(script=PRODUCTION_LAUNCHER) as process:
        device.send()
        device.wait_until_applied(database)
        wait_for("the alert is opened", lambda: bool(transitions(database)), 90)
        assert process.poll() is None
    rows = transitions(database)
    assert by_alert(rows) == {(device.device_id, "offline"): ["opened"]}
    values = latencies(rows)
    report(values)
    assert 0 <= values["offline opened"][0] < 60


def test_long_consumer_downtime_raises_no_offline(database, tmp_path):
    """One device sends during the downtime, and another one stops for good."""
    alive, dead = Device(tmp_path), Device(tmp_path)
    with running_consumer(script=LAUNCHER) as process:
        for device in (alive, dead):
            device.send()
            device.wait_until_applied(database)
        wait_for("both partitions are watched", lambda: watched(database) == 2, 30)
        process.send_signal(signal.SIGTERM)
        process.communicate(timeout=60)
    time.sleep(OFFLINE_AFTER + 10)
    alive.send()
    assert transitions(database) == []

    restarted = datetime.now(UTC)
    with running_consumer(script=LAUNCHER):
        alive.wait_until_applied(database)

        def reported() -> bool:
            alive.send()  # Keeps sending.
            return bool(transitions(database))

        wait_for("the dead device is reported", reported, 90)
        # The silence was counted again from the restart, and not from before it.
        [row] = transitions(database)
        assert row["device_id"] == dead.device_id
        counted = (row["recorded_at"] - restarted).total_seconds()
        print(f"reported {counted:.0f} s after the restart")
        assert counted >= OFFLINE_AFTER


def watched(database: Connection) -> int:
    row = database.execute(
        "SELECT count(*) FROM alert_partitions WHERE watched_until IS NOT NULL"
    ).fetchone()
    assert row is not None
    return row[0]


def test_event_hubs_outage_raises_no_offline(checkpoints, database, tmp_path):
    device, heartbeat = Device(tmp_path), tmp_path / "heartbeat"
    options = ("--heartbeat-file", heartbeat)
    with running_consumer(*options, script=LAUNCHER) as process:
        device.send()
        device.wait_until_applied(database)
        wait_for("the partition is watched", lambda: watched(database) == 1, 30)
        _docker("pause")
        try:
            # Longer than the offline limit. The questions get no answer at all.
            beats = heartbeats_during(heartbeat, OFFLINE_AFTER + 10)
        finally:
            _docker("unpause")
        # The device can send again, but nothing proves anything about the pause.
        for _ in range(6):
            device.send()
            time.sleep(2)
        device.wait_until_applied(database, 90)
        assert transitions(database) == []
        process.send_signal(signal.SIGTERM)
        _, errors = process.communicate(timeout=60)
    assert "cannot look for silent devices" in errors
    print(f"{len(beats)} heartbeats during the outage")
    assert len(beats) >= 3


def _docker(action: str) -> None:
    done = subprocess.run(
        ["docker", action, EMULATOR], capture_output=True, text=True, timeout=60
    )
    assert done.returncode == 0, done.stderr


# Crashes and outages


def test_killed_after_commit_before_checkpoint(checkpoints, database, tmp_path):
    device = Device(tmp_path)
    before = checkpoints.offsets(ALERTING_CONSUMER_GROUP)
    device.send(80, co2=1500)
    never = ("--checkpoint-every", 1_000_000, "--checkpoint-seconds", 3600)
    with running_consumer(*never, script=LAUNCHER) as process:
        device.wait_until_applied(database)
        kill(process)
    assert checkpoints.offsets(ALERTING_CONSUMER_GROUP) == before
    [opened] = transitions(database)

    device.send(80, co2=500)
    with running_consumer("--stop-after-idle", 5, script=LAUNCHER) as process:
        output, errors = process.communicate(timeout=90)
        assert process.returncode == 0, errors
    summary = Counter(json.loads(output))
    assert summary == {"processed": 160, "already_applied": 80, "applied": 80}
    rows = transitions(database)
    assert rows[0] == opened
    assert by_alert(rows) == {(device.device_id, "co2_high"): OPENED_AND_CLOSED}


def test_killed_inside_a_transaction(database, tmp_path):
    device = Device(tmp_path)
    device.send(80, co2=1500)

    def waiting() -> bool:
        row = database.execute(
            "SELECT count(*) FROM pg_locks "
            "WHERE NOT granted AND relation = 'alert_transitions'::regclass"
        ).fetchone()
        return row is not None and row[0] > 0

    # The lock stops the consumer after it has saved the new state of the device, and
    # before it can record the transition and commit.
    with (
        connect_as(DatabaseRole.MIGRATOR) as blocker,
        running_consumer(script=LAUNCHER) as process,
        blocker.transaction(),
    ):
        # Held until the consumer has claimed the device's partition, which can take longer
        # than the 15 seconds that a connection may normally be idle in a transaction.
        blocker.execute("SET LOCAL idle_in_transaction_session_timeout = 0")
        blocker.execute("LOCK TABLE alert_transitions IN SHARE MODE")
        wait_for("the consumer waits inside its transaction", waiting)
        kill(process)
    wait_for("the server has ended that transaction", lambda: not waiting())
    # Message 61 opens the alert, after 10 minutes. Earlier messages can have arrived, and
    # been committed, in a batch of their own. The batch with message 61 left nothing.
    state = device.state(database)
    assert state is None or state[0] < 61
    assert transitions(database) == []

    with running_consumer(script=LAUNCHER):
        device.wait_until_applied(database)
    [opened] = transitions(database)
    assert (opened["alert_type"], opened["transition"]) == ("co2_high", "opened")
    assert (opened["device_id"], opened["sequence_number"]) == (device.device_id, 61)


def test_database_outage(checkpoints, tmp_path):
    device, heartbeat = Device(tmp_path), tmp_path / "heartbeat"
    options = ("--checkpoint-every", 1, "--heartbeat-file", heartbeat)
    with running_consumer(*options, script=LAUNCHER) as process:
        with connect_as(DatabaseRole.MIGRATOR) as database:
            device.send()
            device.wait_until_applied(database)
            wait_for("the partition is watched", lambda: watched(database) == 1, 30)
        time.sleep(1)
        docker("stop")
        try:
            saved = checkpoints.offsets(ALERTING_CONSUMER_GROUP)
            device.send(80, co2=1500)
            time.sleep(2)
            beats = heartbeats_during(heartbeat, OFFLINE_AFTER + 5)
            assert process.poll() is None
            assert checkpoints.offsets(ALERTING_CONSUMER_GROUP) == saved
        finally:
            start_postgres()
        with connect_as(DatabaseRole.MIGRATOR) as database:
            device.wait_until_applied(database, 90)
            rows = transitions(database)
            # The CO2 alert from the outage, and no offline alert because of it.
            assert by_alert(rows) == {(device.device_id, "co2_high"): ["opened"]}
        process.send_signal(signal.SIGTERM)
        _, errors = process.communicate(timeout=60)
        assert process.returncode == 0, errors
    print(f"{len(beats)} heartbeats during the outage")
    assert len(beats) >= 3
    assert "the database works again" in errors


def test_decommission_command(database, tmp_path):
    device = Device(tmp_path)
    device.send()
    with running_consumer("--stop-after-idle", 5, script=LAUNCHER) as process:
        process.communicate(timeout=90)
    database.execute(
        "UPDATE alert_partitions SET watched_from = now(), "
        "watched_until = now() + interval '16 minutes'"
    )
    command = ("telemetry_pipeline.decommission", "--mode", "emulator")
    output = python(*command, "--device", device.device_id)
    assert json.loads(output) == {"device": device.device_id, "closed_alerts": []}
