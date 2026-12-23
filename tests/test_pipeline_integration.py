"""End-to-end tests against the local containers. Requires `make up`.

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
import time
import urllib.request
from collections import Counter, defaultdict
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from azure.eventhub import EventHubConsumerClient
from azure.eventhub.extensions.checkpointstoreblob import BlobCheckpointStore
from azure.storage.blob import ContainerClient

from telemetry_pipeline.settings import (
    AZURITE_CONNECTION_STRING,
    CHECKPOINT_CONTAINER,
    CONSUMER_GROUP,
    EMULATOR_CONNECTION_STRING,
    EVENT_HUB,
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

type Result = dict[str, Any]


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
        with EventHubConsumerClient.from_connection_string(
            EMULATOR_CONNECTION_STRING, consumer_group=group, eventhub_name=EVENT_HUB
        ) as client:
            for partition in client.get_partition_ids():
                end = client.get_partition_properties(partition)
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
    return read_jsonl(path)


def send(path: Path) -> None:
    python("telemetry_pipeline.sender", "--input", path, "--speed", 0)


def consume(path: Path, *args: object) -> tuple[list[Result], dict[str, int]]:
    """Return the results and the summary."""
    output = python(
        "telemetry_pipeline.consumer", "--mode", "emulator", "--output", path, *args
    )
    return read_jsonl(path), json.loads(output)


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text().splitlines()]


def payload_key(payload: str) -> tuple[str, str, int]:
    body = json.loads(payload)
    return body["device_id"], body["boot_id"], body["sequence_number"]


def unique_events(results: list[Result]) -> list[Result]:
    """One result per event. At-least-once processing may repeat some."""
    return list({(r["partition"], r["offset"]): r for r in reversed(results)}.values())[::-1]


def keys(results: list[Result]) -> set[tuple[str, str, int]]:
    return {tuple(r["message_key"]) for r in results if "message_key" in r}


def test_end_to_end_with_faults(container_access, tmp_path):
    start_at_the_end(container_access)
    faults = [arg for name, n in FAULTS.items() for arg in ("--fault", f"{name}={n}x")]
    sent = simulate(tmp_path / "messages.jsonl", 20, *faults)
    send(tmp_path / "messages.jsonl")
    results, summary = consume(tmp_path / "results.jsonl", "--stop-after-idle", 5)

    # The answer key. Only this test may read injected_fault.
    injected = Counter(line["injected_fault"] for line in sent)
    for fault, count in FAULTS.items():
        assert fault == "silent" or injected[fault] == count
    expected = Counter(EXPECTED_REASON[line["injected_fault"]] for line in sent)

    events = unique_events(results)
    assert Counter(r.get("reason") for r in events) == expected
    assert summary["processed"] == len(results)
    assert summary["valid"] == sum("message_key" in r for r in results)

    valid = [line for line in sent if EXPECTED_REASON[line["injected_fault"]] is None]
    assert keys(results) == {payload_key(line["payload"]) for line in valid}

    # The controlled shutdown saved every pending checkpoint.
    last_offsets = {r["partition"]: int(r["offset"]) for r in results}
    assert container_access.offsets().items() >= last_offsets.items()

    # Ordering: one sensor maps to one partition, so its messages stay in order.
    # A duplicate's second copy is late by design, so only first arrivals count.
    late = {
        payload_key(line["payload"])
        for line in sent
        if line["injected_fault"] in ("out_of_order", "delayed")
    }
    partitions = defaultdict(set)
    arrivals = defaultdict(list)
    for result in events:
        if "message_key" not in result:
            continue
        device_id, boot_id, sequence_number = result["message_key"]
        partitions[device_id].add(result["partition"])
        key = (device_id, boot_id, sequence_number)
        if key not in late and sequence_number not in arrivals[device_id, boot_id]:
            arrivals[device_id, boot_id].append(sequence_number)

    assert len(partitions) == 20
    assert all(len(used) == 1 for used in partitions.values())
    assert len(arrivals) == 20 + FAULTS["reboot"]
    for sequence_numbers in arrivals.values():
        assert sequence_numbers == sorted(sequence_numbers)


@dataclass
class Restart:
    """One sensor, so one partition, consumed in two runs."""

    sent: list[dict[str, str]]
    first: list[Result]
    second: list[Result]
    before: dict[str, int]  # Checkpoint offsets per partition.
    between: dict[str, int]
    other_groups_between: list[dict[str, int]]
    blob_names_between: list[str]


@pytest.fixture(scope="module")
def restart(container_access, tmp_path_factory) -> Restart:
    # Shared by two tests, because every start and stop of a consumer is slow.
    path = tmp_path_factory.mktemp("restart")
    start_at_the_end(container_access)
    before = container_access.offsets()
    sent = simulate(path / "messages.jsonl", 1)
    send(path / "messages.jsonl")

    options = ("--checkpoint-every", 1)
    first, _ = consume(path / "first.jsonl", *options, "--stop-after-events", 25)
    between = container_access.offsets()
    others = [container_access.offsets(group) for group in ("alerting", "$Default")]
    blob_names = container_access.blob_names()

    # Another group that is already at the end must not affect this one.
    container_access.move_to_end("alerting")
    second, _ = consume(path / "second.jsonl", *options, "--stop-after-idle", 5)
    return Restart(sent, first, second, before, between, others, blob_names)


def test_restart_continues_from_the_checkpoint(restart):
    first, second = restart.first, restart.second
    all_keys = {payload_key(line["payload"]) for line in restart.sent}
    assert len(all_keys) == len(restart.sent) == 60

    # The first run stopped partway, and its last checkpoint was saved.
    assert 25 <= len(first) < 60
    [partition] = {result["partition"] for result in first}
    saved = restart.between[partition]
    assert saved == int(first[-1]["offset"])
    assert saved != restart.before.get(partition)

    # The second run started at the checkpoint, not at the beginning.
    assert {result["partition"] for result in second} == {partition}
    assert int(second[0]["offset"]) > saved

    # At least once: nothing is missing, and repeats are allowed.
    assert keys(first) | keys(second) == all_keys
    duplicates = len(first) + len(second) - len(all_keys)
    print(f"first run {len(first)}, second run {len(second)}, duplicates {duplicates}")
    assert duplicates >= 0


def test_checkpoints_belong_to_the_consumer_group(restart):
    assert restart.between
    assert restart.other_groups_between == [{}, {}]
    prefix = f"localhost/{EVENT_HUB}/{CONSUMER_GROUP}/checkpoint/"
    assert all(name.startswith(prefix) for name in restart.blob_names_between)

    # "alerting" was at the end by now, so only the checkpoint of "processing"
    # explains why the second run received exactly the rest.
    assert len(restart.second) >= len(restart.sent) - len(restart.first) > 0


# The consumer's command line, but a crashed consumer's partitions become free
# after 12 seconds (six times the interval) instead of 60.
FAST_TAKEOVER_CONSUMER = """
from telemetry_pipeline import consumer
consumer.LOAD_BALANCING_SECONDS = 2.0
consumer.main()
"""


def start_fast_takeover_consumer(path: Path, *args: object) -> subprocess.Popen[str]:
    options = ("--mode", "emulator", "--output", path, "--checkpoint-every", 7, *args)
    return subprocess.Popen(
        [sys.executable, "-c", FAST_TAKEOVER_CONSUMER, *map(str, options)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def wait_for_lines(path: Path, count: int, process: subprocess.Popen[str]) -> None:
    deadline = time.monotonic() + 60
    while not path.exists() or path.read_bytes().count(b"\n") < count:
        assert process.poll() is None, "the consumer stopped by itself"
        assert time.monotonic() < deadline, f"no {count} results within 60 seconds"
        time.sleep(0.002)


def test_no_message_is_lost_when_the_consumer_is_killed(container_access, tmp_path):
    start_at_the_end(container_access)
    # More events than the consumer takes from a partition in one visit (300), so
    # that some must remain when it is killed.
    sent = simulate(tmp_path / "messages.jsonl", 1, "--interval", 1)
    all_keys = {payload_key(line["payload"]) for line in sent}
    assert len(all_keys) == len(sent) == 600
    send(tmp_path / "messages.jsonl")

    crashing = start_fast_takeover_consumer(tmp_path / "first.jsonl")
    try:
        # The end of the first visit. The last checkpoint was after 294 events, so
        # the crash should leave results that no checkpoint covers.
        wait_for_lines(tmp_path / "first.jsonl", 300, crashing)
    finally:
        crashing.kill()  # SIGKILL, so no shutdown code can run.
        output, _ = crashing.communicate(timeout=10)
    assert crashing.returncode == -signal.SIGKILL
    assert output == ""  # Not even the summary was printed.

    first = read_jsonl(tmp_path / "first.jsonl")
    assert 300 <= len(first) < len(sent)
    [partition] = {result["partition"] for result in first}
    saved = container_access.offsets()[partition]
    # The checkpoint never passes the last result that was written.
    assert saved <= int(first[-1]["offset"])

    restarted = start_fast_takeover_consumer(
        tmp_path / "second.jsonl", "--stop-after-idle", 5
    )
    try:
        _, errors = restarted.communicate(timeout=90)
    finally:
        restarted.kill()
    assert restarted.returncode == 0, errors
    second = read_jsonl(tmp_path / "second.jsonl")
    assert int(second[0]["offset"]) > saved  # Not from the beginning.

    assert keys(first) | keys(second) == all_keys
    duplicates = len(first) + len(second) - len(all_keys)
    # Exactly the events that were written but not yet covered by a checkpoint.
    assert duplicates == sum(int(result["offset"]) > saved for result in first)
    print(
        f"killed after {len(first)}, second run {len(second)}, duplicates {duplicates}"
    )
