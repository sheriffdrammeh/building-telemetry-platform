"""KEDA scales the consumers in the local kind cluster. Run with `make test-scaling`.

First the test proves that KEDA reads the checkpoints the consumer writes. Without
that, KEDA would also scale up, but because it sees no progress at all. The second test
does the same with the alerting consumer, whose alerts must not depend on which pod has a
partition. The last one stops the database for more than three minutes.
"""

import json
import random
import re
import subprocess
import sys
import time
import uuid
from collections import defaultdict
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from azure.eventhub import EventData, EventHubProducerClient, parse_connection_string
from azure.storage.blob import ContainerClient
from database_access import connect_as, docker, start_postgres, stored_keys

from telemetry_pipeline.consumer import LOAD_BALANCING_SECONDS
from telemetry_pipeline.database import Connection
from telemetry_pipeline.sender import Message, read_messages, to_event
from telemetry_pipeline.settings import (
    ALERTING_CONSUMER_GROUP,
    AZURITE_CONNECTION_STRING,
    CHECKPOINT_CONTAINER,
    CONSUMER_GROUP,
    EMULATOR_CONNECTION_STRING,
    EVENT_HUB,
    EVENT_HUB_VARIABLE,
    STORAGE_VARIABLE,
    DatabaseRole,
    checkpoint_container,
)

pytestmark = pytest.mark.integration

NAME = "telemetry-consumer"
ALERTING = "telemetry-alerting"
MISMATCH = "host-mismatch"
PARTITIONS = 16
SENSORS = 200
BACKLOG = 40_000
# The emulator throttles at 1000 events per second, like one Azure throughput unit.
SEND_PER_SECOND = 900
# An ownership record that is not renewed for this long has expired.
OWNERSHIP_EXPIRY = timedelta(seconds=6 * LOAD_BALANCING_SECONDS)

type Key = tuple[str, str, int]


def run(*command: str, stdin: str | None = None) -> str:
    done = subprocess.run(
        command, input=stdin, capture_output=True, text=True, timeout=60
    )
    assert done.returncode == 0, f"{command}: {done.stderr}"
    return done.stdout


def kubectl(*args: str, stdin: str | None = None) -> str:
    context = ("--context", "kind-telemetry", "--namespace", "telemetry")
    return run("kubectl", *context, *args, stdin=stdin)


def get(kind: str, name: str) -> dict[str, Any]:
    return json.loads(kubectl("get", kind, name, "--output", "json"))


def wait_for(what: str, condition: Callable[[], bool], timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while True:
        try:
            if condition():
                return
        except AssertionError as exc:  # KEDA has no answer while it reconfigures.
            print(f"retrying: {str(exc)[-150:].strip()}")
        assert time.monotonic() < deadline, f"timed out waiting until {what}"
        time.sleep(2)


# The event hub, seen from the host


@pytest.fixture(scope="module")
def producer() -> Iterator[EventHubProducerClient]:
    with EventHubProducerClient.from_connection_string(
        EMULATOR_CONNECTION_STRING, eventhub_name=EVENT_HUB
    ) as client:
        yield client


def partition_ends(producer: EventHubProducerClient) -> dict[str, dict[str, Any]]:
    return {p: producer.get_partition_properties(p) for p in producer.get_partition_ids()}


def retained_events(producer: EventHubProducerClient) -> int:
    return sum(
        end["last_enqueued_sequence_number"] - end["beginning_sequence_number"] + 1
        for end in partition_ends(producer).values()
        if not end["is_empty"]
    )


def send_new_messages(
    producer: EventHubProducerClient, directory: Path, count: int
) -> set[Key]:
    """Send unique valid messages, spread evenly over all partitions."""
    # Always a new seed, so that old results can never pass as new ones.
    seed = random.randrange(1_000_000_000)
    path = directory / f"{seed}.jsonl"
    command = [sys.executable, "-m", "telemetry_sim", "--sensors", str(SENSORS)]
    options = {"--seed": seed, "--duration": count // SENSORS, "--interval": 1}
    run(*command, *(str(x) for o in options.items() for x in o), "--output", str(path))

    by_partition: dict[str, list[EventData]] = defaultdict(list)
    keys: set[Key] = set()
    with path.open(encoding="utf-8") as file:
        for message in read_messages(file):
            partition = int(message.authenticated_device_id.split("-")[1]) % PARTITIONS
            by_partition[str(partition)].append(to_event(message))
            body = json.loads(message.payload)
            keys.add((body["device_id"], body["boot_id"], body["sequence_number"]))
    assert len(keys) == count
    assert len(by_partition) == PARTITIONS
    send_evenly(producer, by_partition)
    print(f"sent {count} messages, simulator seed {seed}")
    return keys


def send_evenly(
    producer: EventHubProducerClient, by_partition: dict[str, list[EventData]]
) -> None:
    """A few events to each partition in turn, not faster than the emulator accepts."""
    longest = max(map(len, by_partition.values()))
    started, sent, size = time.monotonic(), 0, 100
    for first in range(0, longest, size):
        for partition, events in by_partition.items():
            if chunk := events[first : first + size]:
                producer.send_batch(chunk, partition_id=partition)
                sent += len(chunk)
                due = started + sent / SEND_PER_SECOND
                time.sleep(max(0, due - time.monotonic()))
    assert sent == sum(map(len, by_partition.values()))


# KEDA


def lag(scaled_object: str, group: str = CONSUMER_GROUP) -> int:
    """The value that KEDA gives to the autoscaler."""
    path = (
        "/apis/external.metrics.k8s.io/v1beta1/namespaces/telemetry/"
        f"s0-azure-eventhub-{group}"
        f"?labelSelector=scaledobject.keda.sh%2Fname%3D{scaled_object}"
    )
    [item] = json.loads(kubectl("get", "--raw", path))["items"]
    # A Kubernetes quantity: 1500m is 1.5, and 2k is 2000.
    number, unit = re.fullmatch(r"(\d+)([mkMG]?)", item["value"]).groups()
    scale = {"m": 0.001, "": 1, "k": 10**3, "M": 10**6, "G": 10**9}[unit]
    return round(int(number) * scale)


def is_ready(scaled_object: str) -> bool:
    conditions = get("scaledobject", scaled_object).get("status", {}).get("conditions", [])
    return any(c["type"] == "Ready" and c["status"] == "True" for c in conditions)


def connection_strings() -> tuple[str, str]:
    """What KEDA uses, from the Secret its TriggerAuthentication refers to."""
    references = {
        item["parameter"]: (item["name"], item["key"])
        for item in get("triggerauthentication", NAME)["spec"]["secretTargetRef"]
    }
    values = []
    for parameter in ("connection", "storageConnection"):
        name, key = references[parameter]
        template = f"go-template={{{{index .data {json.dumps(key)} | base64decode}}}}"
        values.append(kubectl("get", "secret", name, "--output", template))
    return values[0], values[1]


@pytest.fixture
def mismatched_scaled_object() -> Iterator[None]:
    """Like the real one, but it reaches the same emulator by its IP address.

    It scales a Deployment without pods of its own, never the consumer.
    """
    network = '{{(index .NetworkSettings.Networks "telemetry-platform_default").IPAddress}}'
    container = "telemetry-platform-eventhubs-emulator-1"
    address = run("docker", "inspect", container, "--format", network).strip()
    event_hub, storage = connection_strings()
    host = parse_connection_string(event_hub).fully_qualified_namespace
    assert address and address != host

    spec = get("scaledobject", NAME)["spec"]
    trigger = spec["triggers"][0]
    # High enough that KEDA does not cap the value it reports.
    trigger["metadata"]["unprocessedEventThreshold"] = "1000000000"
    trigger["authenticationRef"]["name"] = MISMATCH
    labels = {"app": MISMATCH}
    pod = {"containers": [{"name": "unused", "image": "unused"}]}
    objects = [
        {
            "apiVersion": "v1",
            "kind": "Secret",
            "stringData": {
                EVENT_HUB_VARIABLE: event_hub.replace(host, address),
                STORAGE_VARIABLE: storage,
            },
        },
        {
            "apiVersion": "keda.sh/v1alpha1",
            "kind": "TriggerAuthentication",
            "spec": {
                "secretTargetRef": [
                    {"parameter": parameter, "name": MISMATCH, "key": key}
                    for parameter, key in (
                        ("connection", EVENT_HUB_VARIABLE),
                        ("storageConnection", STORAGE_VARIABLE),
                    )
                ]
            },
        },
        {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "spec": {
                "replicas": 1,
                "paused": True,  # No pod is ever created.
                "selector": {"matchLabels": labels},
                "template": {"metadata": {"labels": labels}, "spec": pod},
            },
        },
        {
            "apiVersion": "keda.sh/v1alpha1",
            "kind": "ScaledObject",
            "spec": {
                "scaleTargetRef": {"name": MISMATCH},
                "minReplicaCount": 1,
                "maxReplicaCount": 1,
                "triggers": [trigger],
            },
        },
    ]
    items = [item | {"metadata": {"name": MISMATCH}} for item in objects]
    manifest = json.dumps({"apiVersion": "v1", "kind": "List", "items": items})
    kubectl("apply", "--filename", "-", stdin=manifest)
    try:
        yield
    finally:
        kubectl("delete", "--ignore-not-found", "--filename", "-", stdin=manifest)


@contextmanager
def paused_consumer(name: str = NAME) -> Iterator[None]:
    """Like an outage: no consumer runs, so the events pile up."""
    annotation = "autoscaling.keda.sh/paused-replicas"
    kubectl("annotate", "scaledobject", name, f"{annotation}=0", "--overwrite")
    try:
        wait_for("the consumer has stopped", lambda: not pods(name), 60)
        yield
    finally:
        kubectl("annotate", "scaledobject", name, f"{annotation}-")


# The consumer pods


def pods(name: str = NAME) -> list[str]:
    """Pods that are not being deleted."""
    selector = f"app.kubernetes.io/instance={name}"
    listed = json.loads(kubectl("get", "pods", "-l", selector, "--output", "json"))
    return [
        pod["metadata"]["name"]
        for pod in listed["items"]
        if "deletionTimestamp" not in pod["metadata"]
    ]


def restarts() -> dict[str, int]:
    """Container restarts per pod of both consumers, by the pod's unique id.

    Without pods that are being deleted: after scaling down they disappear by themselves.
    A pod that replaces another one has a new id.
    """
    selector = f"app.kubernetes.io/instance in ({NAME},{ALERTING})"
    listed = json.loads(kubectl("get", "pods", "-l", selector, "--output", "json"))
    return {
        pod["metadata"]["uid"]: status["restartCount"]
        for pod in listed["items"]
        if "deletionTimestamp" not in pod["metadata"]
        for status in pod["status"].get("containerStatuses", [])
    }


# The database, seen from the host


@pytest.fixture
def database() -> Iterator[Connection]:
    with connect_as(DatabaseRole.MIGRATOR) as connection:
        yield connection


def count(database: Connection, table: str) -> int:
    [(rows,)] = database.execute(f"SELECT count(*) FROM {table}")
    return rows


def sizes(database: Connection) -> dict[str, int]:
    """Bytes used by the table and by each index on it."""
    rows = database.execute("""
        SELECT relname, pg_relation_size(oid) FROM pg_class
        WHERE oid = 'measurements'::regclass OR oid IN (
            SELECT indexrelid FROM pg_index WHERE indrelid = 'measurements'::regclass
        )
        ORDER BY relkind DESC, relname
    """)
    return dict(rows.fetchall())


def owners(
    container: ContainerClient, host: str, group: str = CONSUMER_GROUP
) -> dict[str, set[str]]:
    """Partitions per consumer, from the ownership records that have not expired."""
    prefix = f"{host}/{EVENT_HUB}/{group}/ownership/"
    oldest = datetime.now(UTC) - OWNERSHIP_EXPIRY
    owned: dict[str, set[str]] = defaultdict(set)
    for blob in container.list_blobs(name_starts_with=prefix, include=["metadata"]):
        owner = blob.metadata["ownerid"]
        if owner and blob.last_modified > oldest:
            owned[owner].add(blob.name.removeprefix(prefix))
    return dict(owned)


# The tests


@pytest.fixture(scope="module")
def container() -> Iterator[ContainerClient]:
    with ContainerClient.from_connection_string(
        AZURITE_CONNECTION_STRING, CHECKPOINT_CONTAINER
    ) as client:
        yield client


def assert_same_checkpoints(
    producer: EventHubProducerClient, container: ContainerClient, directory: Path
) -> str:
    """Return the namespace host that the consumer and KEDA share."""
    # What the consumer pods use.
    [pod_container] = get("deployment", NAME)["spec"]["template"]["spec"]["containers"]
    environ = {item["name"]: item.get("value") for item in pod_container["env"]}
    host = environ["TELEMETRY_EMULATOR_HOST"]

    # What KEDA uses.
    event_hub, storage = connection_strings()
    connection = parse_connection_string(event_hub)
    metadata = get("scaledobject", NAME)["spec"]["triggers"][0]["metadata"]
    assert connection.fully_qualified_namespace == host
    assert connection.eventhub_name == EVENT_HUB
    assert f"//{environ['TELEMETRY_AZURITE_HOST']}:10000/" in storage
    assert metadata["consumerGroup"] == CONSUMER_GROUP
    assert metadata["blobContainer"] == CHECKPOINT_CONTAINER
    assert metadata["checkpointStrategy"] == "blobMetadata"

    # The blobs that the pods really write, at the path that KEDA builds: only the
    # consumer group is lowercased there.
    send_new_messages(producer, directory, 10 * SENSORS)
    ends = {
        partition: end["last_enqueued_sequence_number"]
        for partition, end in partition_ends(producer).items()
    }
    keda_path = (
        f"{connection.fully_qualified_namespace}/{connection.eventhub_name}/"
        f"{metadata['consumerGroup'].lower()}/checkpoint/"
    )

    def checkpoints() -> dict[str, int]:
        blobs = container.list_blobs(name_starts_with=keda_path, include=["metadata"])
        return {
            blob.name.removeprefix(keda_path): int(blob.metadata["sequencenumber"])
            for blob in blobs
        }

    wait_for("every partition is checkpointed", lambda: checkpoints() == ends, 90)
    return host


def test_scaling(producer, container, database, mismatched_scaled_object, tmp_path):
    host = assert_same_checkpoints(producer, container, tmp_path)
    # The proof that KEDA reads those blobs: it sees no lag. With another host it
    # counts every event, and yet reports that it is ready.
    wait_for("KEDA reports a lag of 0", lambda: lag(NAME) == 0, 30)
    wait_for("the mismatched ScaledObject is ready", lambda: is_ready(MISMATCH), 30)
    assert lag(MISMATCH) == retained_events(producer) > 0
    print(f"checkpoint path {host}/{EVENT_HUB}/{CONSUMER_GROUP}/checkpoint/ is shared")
    print(f"lag 0; with a mismatched host it would be {lag(MISMATCH)}")
    wait_for("there is one pod", lambda: len(pods()) == 1, 120)

    rows_before, sizes_before = count(database, "measurements"), sizes(database)
    dead_before = count(database, "dead_letters")
    with paused_consumer():
        expected = send_new_messages(producer, tmp_path, BACKLOG)
    started = time.monotonic()
    wait_for("KEDA reports the backlog", lambda: lag(NAME) > 0, 30)
    most_pods, most_owners, last = 0, {}, None
    deadline = started + 420
    while True:
        running, unprocessed, owned = pods(), lag(NAME), owners(container, host)
        most_pods = max(most_pods, len(running))
        most_owners = max(most_owners, owned, key=len)
        if (state := (len(running), len(owned), unprocessed)) != last:
            seconds = time.monotonic() - started
            print(f"{seconds:4.0f} s: {state[0]} pods, {state[1]} owners, lag {state[2]}")
            last = state
        if most_pods > 1 and len(running) == 1 and unprocessed == 0:
            break
        assert time.monotonic() < deadline, "the consumer did not scale back to 1"
        time.sleep(2)

    assert 1 < most_pods <= PARTITIONS
    assert len(most_owners) > 1
    print("partitions per owner:", sorted(map(sorted, most_owners.values())))

    # Exactly the messages that were sent: the count finds duplicates, the keys losses.
    stored = count(database, "measurements") - rows_before
    assert stored == len(expected) == 40_000
    assert stored_keys(database, expected) == expected
    assert count(database, "dead_letters") == dead_before
    print(f"{stored} rows stored by at most {most_pods} pods at once, no dead letters")
    for name, size in sizes(database).items():
        grown = size - sizes_before[name]
        print(f"{name}: {grown} bytes, {grown / stored:.1f} per row")


# Alerting


def co2_series(count: int, high: int, low: int) -> dict[str, list[EventData]]:
    """New devices, spread over all partitions, with high CO2 and then low CO2."""
    prefix = f"kind-{uuid.uuid4().hex[:8]}"
    start = datetime(2026, 12, 28, 8, 0, tzinfo=UTC)
    by_partition: dict[str, list[EventData]] = defaultdict(list)
    boots = [str(uuid.uuid4()) for _ in range(count)]
    for number in range(high + low):
        measured_at = start + timedelta(seconds=10 * number)
        co2 = 1500 if number < high else 500
        for index, boot_id in enumerate(boots):
            device_id = f"{prefix}-{index:03d}"
            payload = {
                "schema_version": 1,
                "device_id": device_id,
                "boot_id": boot_id,
                "sequence_number": number + 1,
                "measured_at": measured_at.isoformat(),
                "measurements": {"temperature": 21.0, "humidity": 45.0, "co2": co2},
            }
            message = Message(device_id, json.dumps(payload), measured_at)
            by_partition[str(index % PARTITIONS)].append(to_event(message))
    return dict(by_partition)


def alerts(database: Connection, devices: list[str]) -> dict[str, list[tuple[str, str]]]:
    rows = database.execute(
        "SELECT device_id, alert_type, transition FROM alert_transitions "
        "WHERE device_id = ANY(%s) ORDER BY id",
        [devices],
    )
    result: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for device_id, alert_type, transition in rows:
        result[device_id].append((alert_type, transition))
    return dict(result)


def device_ids(by_partition: dict[str, list[EventData]]) -> list[str]:
    bodies = (json.loads(e.body_as_str()) for es in by_partition.values() for e in es)
    return sorted({body["device_id"] for body in bodies})


def test_alerting_scales_without_wrong_transitions(producer, database):
    """Partitions move between pods in the middle of the devices' alerts."""
    metadata = get("scaledobject", ALERTING)["spec"]["triggers"][0]["metadata"]
    name = checkpoint_container(ALERTING_CONSUMER_GROUP)
    assert (metadata["consumerGroup"], metadata["blobContainer"]) == (
        ALERTING_CONSUMER_GROUP,
        name,
    )
    wait_for("alerting has caught up", lambda: lag(ALERTING, "alerting") == 0, 180)

    events = co2_series(10 * PARTITIONS, high=70, low=70)
    devices = device_ids(events)
    with paused_consumer(ALERTING):
        send_evenly(producer, events)
    [pod_container] = get("deployment", ALERTING)["spec"]["template"]["spec"]["containers"]
    environ = {item["name"]: item.get("value") for item in pod_container["env"]}
    host = environ["TELEMETRY_EMULATOR_HOST"]

    expected = [("co2_high", "opened"), ("co2_high", "closed")]
    most_pods, most_owners, started = 0, 0, time.monotonic()
    with ContainerClient.from_connection_string(AZURITE_CONNECTION_STRING, name) as client:
        while True:
            most_pods = max(most_pods, len(pods(ALERTING)))
            most_owners = max(most_owners, len(owners(client, host, "alerting")))
            found = alerts(database, devices)
            closed = sum(("co2_high", "closed") in rows for rows in found.values())
            if closed == len(devices):
                break
            assert time.monotonic() < started + 300, f"{closed} alerts were closed"
            time.sleep(2)
    print(
        f"{len(devices)} alerts opened and closed in {time.monotonic() - started:.0f} s, "
        f"by at most {most_pods} pods with {most_owners} owners"
    )
    assert most_pods > 1
    assert most_owners > 1
    assert found == {device_id: expected for device_id in devices}


def test_database_outage_does_not_restart_pods(producer, tmp_path):
    wait_for("there is one pod", lambda: len(pods()) == 1 and lag(NAME) == 0, 180)
    wait_for(
        "there is one alerting pod",
        lambda: len(pods(ALERTING)) == 1 and lag(ALERTING, "alerting") == 0,
        180,
    )
    before = restarts()
    docker("stop")
    try:
        expected = send_new_messages(producer, tmp_path, 10 * SENSORS)
        events = co2_series(PARTITIONS, high=70, low=0)
        send_evenly(producer, events)
        sent = len(expected) + sum(map(len, events.values()))
        wait_for("KEDA reports the messages", lambda: lag(NAME) == sent, 60)
        # The probe allows 120 seconds in these test values, and restarts the pod after
        # two failures, 30 seconds apart. Without heartbeats it would do so by now.
        time.sleep(200)
        assert lag(NAME) == lag(ALERTING, "alerting") == sent  # Still no checkpoint.
        during = restarts()
    finally:
        start_postgres()
    assert before.items() <= during.items()  # The same pod, not a replacement.
    assert set(during.values()) == {0}

    with connect_as(DatabaseRole.MIGRATOR) as connection:
        wait_for(
            "every row is stored",
            lambda: stored_keys(connection, expected) == expected,
            120,
        )
        devices = device_ids(events)
        opened = {device_id: [("co2_high", "opened")] for device_id in devices}
        wait_for(
            "every alert is opened", lambda: alerts(connection, devices) == opened, 120
        )
    wait_for("everything is checkpointed", lambda: lag(NAME) == 0, 60)
    wait_for("alerting is checkpointed", lambda: lag(ALERTING, "alerting") == 0, 60)
    assert set(restarts().values()) == {0}
    print(f"{len(expected)} rows stored and {len(devices)} alerts opened after the outage")
    print("no pod restarted")
