"""End-to-end tests against the local containers. Requires `make up`.

Some tests stop or freeze the PostgreSQL container, and always start it again.

The tests share one event hub, which keeps events for up to an hour or until the
emulator stops. Each test therefore starts from a checkpoint at the current end of
every partition, so that it does not see events from an earlier test or run. The
simulator seed is always new, so old message keys can never pass as new ones.
"""

import json
import random
import signal
import subprocess
import sys
import threading
import time
import urllib.request
from collections import Counter, defaultdict
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import pytest
from azure.eventhub import EventHubConsumerClient
from azure.eventhub.extensions.checkpointstoreblob import BlobCheckpointStore
from azure.storage.blob import ContainerClient
from database_access import (
    connect_as,
    docker,
    start_postgres,
    stored_keys,
)

from telemetry_pipeline.database import Connection
from telemetry_pipeline.settings import (
    AZURITE_CONNECTION_STRING,
    CHECKPOINT_CONTAINER,
    CONSUMER_GROUP,
    EMULATOR_CONNECTION_STRING,
    EVENT_HUB,
    DatabaseRole,
)

pytestmark = pytest.mark.integration

# What the platform should conclude for each fault. None means valid.
EXPECTED_REASON = {
    "none": None,
    "reboot": None,
    "duplicate": None,
    "out_of_order": None,
    "delayed": None,
    "out_of_range": "out_of_range",
    "spoofed_identity": "identity_mismatch",
}
# Every fault except clock_ahead: the simulated clock and the broker's clock are
# not the same clock. The unit tests cover it with a controlled enqueued time.
FAULTS = {
    "reboot": 5,
    "silent": 2,
    "duplicate": 20,
    "out_of_order": 21,
    "delayed": 22,
    "out_of_range": 23,
    "spoofed_identity": 24,
}

type Key = tuple[str, str, int]


class Checkpoints:
    """Test access to the checkpoint container."""

    def __init__(self, store: BlobCheckpointStore, container: ContainerClient) -> None:
        self._store = store
        self._container = container

    def blob_names(self) -> list[str]:
        return [name for name in self._container.list_blob_names() if "/checkpoint/" in name]

    def offsets(self, group: str = CONSUMER_GROUP) -> dict[str, int]:
        checkpoints = self._store.list_checkpoints("localhost", EVENT_HUB, group)
        return {item["partition_id"]: int(item["offset"]) for item in checkpoints}

    def sequence_numbers(self) -> dict[str, int]:
        checkpoints = self._store.list_checkpoints("localhost", EVENT_HUB, CONSUMER_GROUP)
        return {item["partition_id"]: item["sequence_number"] for item in checkpoints}

    def save(self, partition: str, offset: str, sequence_number: int, group: str) -> None:
        self._store.update_checkpoint(
            {
                "fully_qualified_namespace": "localhost",
                "eventhub_name": EVENT_HUB,
                "consumer_group": group,
                "partition_id": partition,
                "offset": offset,
                "sequence_number": sequence_number,
            }
        )

    def move_to_end(self, group: str = CONSUMER_GROUP) -> None:
        """Skip all current events. Only an unused partition gets no checkpoint.

        is_empty is not enough to tell: it is also true when all events have
        expired, and the emulator can still deliver those for a short while.
        """
        with (
            EventHubConsumerClient.from_connection_string(
                EMULATOR_CONNECTION_STRING, consumer_group=group, eventhub_name=EVENT_HUB
            ) as client,
            ThreadPoolExecutor(8) as pool,  # Each question takes half a second.
        ):
            partitions = client.get_partition_ids()
            ends = pool.map(client.get_partition_properties, partitions)
            for partition, end in zip(partitions, ends, strict=True):
                if end["last_enqueued_sequence_number"] >= 0:
                    self.save(
                        partition,
                        end["last_enqueued_offset"],
                        end["last_enqueued_sequence_number"],
                        group,
                    )

    def clear(self) -> None:
        for name in list(self._container.list_blob_names()):
            self._container.delete_blob(name)


@pytest.fixture(scope="module", autouse=True)
def containers() -> None:
    try:
        urllib.request.urlopen("http://localhost:5300/health", timeout=3).close()
    except OSError as exc:
        pytest.fail(f"the emulator is not healthy ({exc}); run `make up` first")


@pytest.fixture(scope="module")
def container_access() -> Iterator[Checkpoints]:
    with (
        ContainerClient.from_connection_string(
            AZURITE_CONNECTION_STRING, CHECKPOINT_CONTAINER
        ) as container,
        BlobCheckpointStore.from_connection_string(
            AZURITE_CONNECTION_STRING, CHECKPOINT_CONTAINER
        ) as store,
    ):
        yield Checkpoints(store, container)


def start_at_the_end(checkpoints: Checkpoints) -> None:
    checkpoints.clear()
    checkpoints.move_to_end()


@pytest.fixture(scope="module")
def database() -> Iterator[Connection]:
    """Connected as the owner of the schema, who can read everything."""
    with connect_as(DatabaseRole.MIGRATOR) as connection:
        yield connection


def python(module: str, *args: object) -> str:
    command = [sys.executable, "-m", module, *map(str, args)]
    done = subprocess.run(command, capture_output=True, text=True, timeout=90)
    assert done.returncode == 0, done.stderr
    return done.stdout


def simulate(path: Path, sensors: int, *args: object) -> list[dict[str, str]]:
    seed = random.randrange(1_000_000)
    print(f"simulator seed {seed}")  # Shown by pytest if the test fails.
    python(
        "telemetry_sim",
        *("--sensors", sensors, "--seed", seed, "--duration", 600, "--output", path),
        *args,
    )
    return [json.loads(line) for line in path.read_text().splitlines()]


def send(path: Path) -> None:
    python("telemetry_pipeline.sender", "--input", path, "--speed", 0)


def consume(*args: object) -> Counter[str]:
    """Return the summary."""
    return Counter(
        json.loads(python("telemetry_pipeline.consumer", "--mode", "emulator", *args))
    )


def payload_key(payload: str) -> Key:
    body = json.loads(payload)
    return body["device_id"], body["boot_id"], body["sequence_number"]


def valid_keys(sent: list[dict[str, str]]) -> set[Key]:
    return {
        payload_key(line["payload"])
        for line in sent
        if EXPECTED_REASON[line["injected_fault"]] is None
    }


def dead_letters(database: Connection, sent: list[dict[str, str]]) -> Counter[str]:
    """Dead letters per reason. The simulator's boot ids make each payload unique."""
    payloads = [line["payload"].encode() for line in sent]
    rows = database.execute(
        "SELECT reason FROM dead_letters WHERE payload = ANY(%s)", [payloads]
    )
    return Counter(reason for (reason,) in rows)


def wait_for(what: str, condition: Callable[[], bool], timeout: float = 60) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, f"timed out waiting until {what}"
        time.sleep(0.02)


def test_end_to_end_with_faults(container_access, database, tmp_path):
    start_at_the_end(container_access)
    faults = [arg for name, n in FAULTS.items() for arg in ("--fault", f"{name}={n}x")]
    sent = simulate(tmp_path / "messages.jsonl", 20, *faults)
    send(tmp_path / "messages.jsonl")
    summary = consume("--stop-after-idle", 5)

    # The answer key. Only these tests may read injected_fault.
    injected = Counter(line["injected_fault"] for line in sent)
    for fault, count in FAULTS.items():
        assert fault == "silent" or injected[fault] == count
    expected = Counter(EXPECTED_REASON[line["injected_fault"]] for line in sent)
    del expected[None]

    assert dead_letters(database, sent) == expected
    assert expected == {"out_of_range": 23, "identity_mismatch": 24}
    keys = valid_keys(sent)
    assert stored_keys(database, keys) == keys

    # Every event has exactly one outcome. At-least-once delivery may add duplicates.
    assert summary["processed"] == sum(summary.values()) / 2 >= len(sent)
    assert summary["stored"] == len(keys)
    assert summary["duplicate"] >= FAULTS["duplicate"]

    # The controlled shutdown saved every pending checkpoint.
    with EventHubConsumerClient.from_connection_string(
        EMULATOR_CONNECTION_STRING, consumer_group="$Default", eventhub_name=EVENT_HUB
    ) as client:
        for partition, position in container_access.sequence_numbers().items():
            end = client.get_partition_properties(partition)
            assert position == end["last_enqueued_sequence_number"]


def read_events(after: dict[str, int], count: int) -> list[tuple[str, str]]:
    """Read (partition, payload) directly from the broker, in order per partition."""
    events: list[tuple[str, str]] = []
    complete = threading.Event()

    def on_events(context, batch) -> None:
        events.extend((context.partition_id, event.body_as_str()) for event in batch)
        if len(events) >= count:
            complete.set()

    with EventHubConsumerClient.from_connection_string(
        EMULATOR_CONNECTION_STRING, consumer_group="$Default", eventhub_name=EVENT_HUB
    ) as client:
        positions = {p: str(after.get(p, -1)) for p in client.get_partition_ids()}
        receiver = threading.Thread(
            target=client.receive_batch,
            args=(on_events,),
            kwargs={"starting_position": positions, "max_wait_time": 0.5},
            daemon=True,
        )
        receiver.start()
        assert complete.wait(60), f"received {len(events)} of {count} events"
    receiver.join(30)
    return events


def test_one_sensor_stays_in_one_partition_and_in_order(container_access, tmp_path):
    start_at_the_end(container_access)
    before = container_access.offsets()
    faults = ("--fault", "reboot=5x", "--fault", "out_of_order=21x")
    sent = simulate(tmp_path / "messages.jsonl", 20, *faults)
    send(tmp_path / "messages.jsonl")

    late = {
        payload_key(line["payload"])
        for line in sent
        if line["injected_fault"] == "out_of_order"
    }
    partitions = defaultdict(set)
    arrivals = defaultdict(list)
    for partition, payload in read_events(before, len(sent)):
        device_id, boot_id, sequence_number = key = payload_key(payload)
        partitions[device_id].add(partition)
        if key not in late:
            arrivals[device_id, boot_id].append(sequence_number)

    assert len(partitions) == 20
    assert all(len(used) == 1 for used in partitions.values())
    assert len(arrivals) == 20 + 5
    for sequence_numbers in arrivals.values():
        assert sequence_numbers == sorted(sequence_numbers)


@dataclass
class Restart:
    """One sensor, so one partition, consumed in two runs."""

    keys: set[Key]
    first: Counter[str]
    second: Counter[str]
    stored_between: set[Key]
    stored_after: set[Key]
    before: dict[str, int]  # Checkpointed sequence number per partition.
    between: dict[str, int]
    other_groups_between: list[dict[str, int]]
    blob_names_between: list[str]


@pytest.fixture(scope="module")
def restart(container_access, database, tmp_path_factory) -> Restart:
    # Shared by two tests, because every start and stop of a consumer is slow.
    path = tmp_path_factory.mktemp("restart") / "messages.jsonl"
    start_at_the_end(container_access)
    before = container_access.sequence_numbers()
    keys = valid_keys(simulate(path, 1))
    send(path)

    first = consume("--checkpoint-every", 1, "--stop-after-events", 25)
    stored_between = stored_keys(database, keys)
    between = container_access.sequence_numbers()
    others = [container_access.offsets(group) for group in ("alerting", "$Default")]
    blob_names = container_access.blob_names()

    # Another group that is already at the end must not affect this one.
    container_access.move_to_end("alerting")
    second = consume("--checkpoint-every", 1, "--stop-after-idle", 5)
    return Restart(
        keys,
        first,
        second,
        stored_between,
        stored_keys(database, keys),
        before,
        between,
        others,
        blob_names,
    )


def test_restart_continues_from_the_checkpoint(restart):
    assert len(restart.keys) == 60

    # The first run stopped partway, and its checkpoint covers exactly what it stored.
    assert restart.first == {"processed": 25, "stored": 25}
    assert len(restart.stored_between) == 25
    [(partition, saved)] = restart.between.items() - restart.before.items()
    assert saved == restart.before.get(partition, -1) + 25

    # The second run did not start at the beginning, and nothing is missing.
    assert restart.second["stored"] == 35
    assert restart.second["processed"] < 60
    assert restart.stored_after == restart.keys


def test_checkpoints_belong_to_the_consumer_group(restart):
    assert restart.between
    assert restart.other_groups_between == [{}, {}]
    prefix = f"localhost/{EVENT_HUB}/{CONSUMER_GROUP}/checkpoint/"
    assert all(name.startswith(prefix) for name in restart.blob_names_between)

    # "alerting" was at the end by now, so only the checkpoint of "processing"
    # explains why the second run received exactly the rest.
    assert restart.second["stored"] == 35


# Crashes

# The consumer's command line, but a crashed consumer's partitions become free
# after 12 seconds (six times the interval) instead of 60.
FAST_TAKEOVER_CONSUMER = """
from telemetry_pipeline import consumer
consumer.LOAD_BALANCING_SECONDS = 2.0
consumer.main()
"""

# With shorter limits, failing attempts stay silent for 17 seconds at most instead of
# 85: 5 to connect, five statements of 2, and a pause of 2.
IMPATIENT_CONSUMER = """
import functools
from telemetry_pipeline import consumer
consumer.connect = functools.partial(consumer.connect, statement_timeout_seconds=2)
consumer._MAX_BACKOFF_SECONDS = 2.0
consumer.main()
"""


@contextmanager
def running_consumer(
    *args: object, script: str = FAST_TAKEOVER_CONSUMER
) -> Iterator[subprocess.Popen[str]]:
    process = subprocess.Popen(
        [
            *(sys.executable, "-c", script, "--mode", "emulator"),
            *map(str, args),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        yield process
    finally:
        process.kill()
        process.wait(10)


def kill(process: subprocess.Popen[str]) -> None:
    assert process.poll() is None, "the consumer stopped by itself"
    process.kill()  # SIGKILL, so no shutdown code can run.
    output, _ = process.communicate(timeout=10)
    assert process.returncode == -signal.SIGKILL
    assert output == ""  # Not even the summary was printed.


def finish_after_the_crash() -> Counter[str]:
    with running_consumer("--stop-after-idle", 5) as process:
        output, errors = process.communicate(timeout=90)
        assert process.returncode == 0, errors
    return Counter(json.loads(output))


def test_killed_after_commit_before_checkpoint(container_access, database, tmp_path):
    start_at_the_end(container_access)
    before = container_access.offsets()
    keys = valid_keys(simulate(tmp_path / "messages.jsonl", 1, "--interval", 1))
    assert len(keys) == 600
    send(tmp_path / "messages.jsonl")

    # It would only checkpoint long after the kill, so everything it has stored is
    # certainly delivered again.
    never = ("--checkpoint-every", 1_000_000, "--checkpoint-seconds", 3600)
    with running_consumer(*never) as process:
        wait_for("rows are stored", lambda: bool(stored_keys(database, keys)))
        kill(process)
    stored = len(stored_keys(database, keys))
    assert container_access.offsets() == before

    summary = finish_after_the_crash()
    print(f"killed after {stored} stored rows, second run {dict(summary)}")
    assert stored > 0
    assert summary["duplicate"] == stored  # Delivered twice,
    assert summary["stored"] == 600 - stored
    assert stored_keys(database, keys) == keys  # but stored once: 0 lost, 0 duplicated.


def test_killed_inside_a_transaction(container_access, database, tmp_path):
    start_at_the_end(container_access)
    before = container_access.offsets()
    options = ("--interval", 1, "--fault", "out_of_range=100x")
    sent = simulate(tmp_path / "messages.jsonl", 1, *options)
    keys = valid_keys(sent)
    send(tmp_path / "messages.jsonl")

    def waiting() -> bool:
        [(count,)] = database.execute(
            "SELECT count(*) FROM pg_locks "
            "WHERE NOT granted AND relation = 'dead_letters'::regclass"
        )
        return count > 0

    # The lock stops the consumer after it has inserted measurements, and before it can
    # insert dead letters and commit.
    with (
        connect_as(DatabaseRole.MIGRATOR) as blocker,
        running_consumer("--checkpoint-every", 1) as process,
    ):
        with blocker.transaction():
            blocker.execute("LOCK TABLE dead_letters IN SHARE MODE")
            wait_for("the consumer waits inside its transaction", waiting)
            kill(process)
        wait_for("the server has ended that transaction", lambda: not waiting())
    assert stored_keys(database, keys) == set()
    assert dead_letters(database, sent) == {}
    assert container_access.offsets() == before

    summary = finish_after_the_crash()
    assert summary["stored"] == len(keys) == 500
    assert stored_keys(database, keys) == keys
    assert dead_letters(database, sent) == {"out_of_range": 100}


# Database outages


def heartbeats_during(path: Path, seconds: float) -> set[float]:
    """The distinct times at which the heartbeat file was touched."""
    seen = set()
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        seen.add(path.stat().st_mtime)
        time.sleep(0.1)
    return seen


@contextmanager
def outage(
    container_access, path: Path, script: str = FAST_TAKEOVER_CONSUMER
) -> Iterator[tuple[Path, set[Key], subprocess.Popen[str]]]:
    """A consumer that has stored 600 messages, with its heartbeat file."""
    start_at_the_end(container_access)
    keys = valid_keys(simulate(path / "first.jsonl", 1, "--interval", 1))
    heartbeat = path / "heartbeat"
    options = ("--checkpoint-every", 1, "--heartbeat-file", heartbeat)
    with (
        connect_as(DatabaseRole.MIGRATOR) as connection,
        running_consumer(*options, script=script) as process,
    ):
        before = container_access.sequence_numbers()
        send(path / "first.jsonl")
        wait_for("rows are stored", lambda: stored_keys(connection, keys) == keys)

        def checkpointed() -> bool:
            now = container_access.sequence_numbers()
            return sum(now.values()) - sum(before.get(p, -1) for p in now) == 600

        wait_for("the checkpoint is written", checkpointed)
        connection.close()  # So that stopping the server does not wait for it.
        yield heartbeat, keys, process


def finish_after_the_outage(process: subprocess.Popen[str], keys: set[Key]) -> str:
    """Wait for every row, and return what the consumer logged."""
    with connect_as(DatabaseRole.MIGRATOR) as connection:
        wait_for(
            "every row is stored", lambda: stored_keys(connection, keys) == keys, 90
        )
        process.send_signal(signal.SIGTERM)
        output, errors = process.communicate(timeout=60)
        assert process.returncode == 0, errors
        assert json.loads(output)["stored"] == len(keys) == 1200
        assert stored_keys(connection, keys) == keys
    return errors


def test_database_outage(container_access, tmp_path):
    with outage(container_access, tmp_path) as (heartbeat, keys, process):
        docker("stop")
        try:
            checkpoints = container_access.offsets()
            keys = keys | valid_keys(
                simulate(tmp_path / "second.jsonl", 1, "--interval", 1)
            )
            send(tmp_path / "second.jsonl")
            time.sleep(3)
            beats = heartbeats_during(heartbeat, 20)
            assert process.poll() is None
            assert container_access.offsets() == checkpoints
        finally:
            start_postgres()
        errors = finish_after_the_outage(process, keys)
    print(f"{len(beats)} heartbeats during 20 seconds without a database\n{errors}")
    assert len(beats) >= 3
    assert "database attempt 3 failed" in errors
    assert "the database works again" in errors


def test_frozen_database_stops_the_heartbeat(container_access, tmp_path):
    with outage(container_access, tmp_path, IMPATIENT_CONSUMER) as (
        heartbeat,
        keys,
        process,
    ):
        # The server's processes stand still, but the connection stays open. No timeout
        # can end such a call, which is what the liveness probe is for.
        docker("pause")
        try:
            keys = keys | valid_keys(
                simulate(tmp_path / "second.jsonl", 1, "--interval", 1)
            )
            send(tmp_path / "second.jsonl")
            time.sleep(5)
            # Well over the 17 seconds that failing attempts can stay silent.
            beats = heartbeats_during(heartbeat, 30)
        finally:
            docker("unpause")
        finish_after_the_outage(process, keys)
    assert len(beats) == 1
