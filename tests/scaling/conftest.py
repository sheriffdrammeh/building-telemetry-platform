"""Every cluster test starts from the same state, whatever ran before it.

A deployment, a backlog or an outage of the database leaves the consumers behind. Without
waiting for them, a test would measure what the previous one left.
"""

import time
from collections.abc import Iterator

import pytest
from azure.eventhub import EventHubProducerClient
from azure.storage.blob import ContainerClient
from database_access import start_postgres
from test_scaling import ALERTING, NAME, get, lag, partition_ends, wait_for

from telemetry_pipeline.settings import (
    ALERTING_CONSUMER_GROUP,
    AZURITE_CONNECTION_STRING,
    CONSUMER_GROUP,
    EMULATOR_CONNECTION_STRING,
    EVENT_HUB,
    checkpoint_container,
)

# The largest backlog of these tests is 40,000 events, which one pod stores in about two
# minutes. An outage adds a pause of up to 30 seconds, and a move of partitions 60.
CAUGHT_UP_SECONDS = 300


def checkpoints(group: str, host: str) -> dict[str, int]:
    """The last processed sequence number of each partition."""
    prefix = f"{host}/{EVENT_HUB}/{group.lower()}/checkpoint/"
    with ContainerClient.from_connection_string(
        AZURITE_CONNECTION_STRING, checkpoint_container(group)
    ) as container:
        return {
            blob.name.removeprefix(prefix): int(blob.metadata["sequencenumber"])
            for blob in container.list_blobs(name_starts_with=prefix, include=["metadata"])
        }


def emulator_host(deployment: str) -> str:
    [container] = get("deployment", deployment)["spec"]["template"]["spec"]["containers"]
    environ = {item["name"]: item.get("value") for item in container["env"]}
    return environ["TELEMETRY_EMULATOR_HOST"]


@pytest.fixture(autouse=True)
def consumers_have_caught_up() -> Iterator[None]:
    """Both consumers have a checkpoint at the end of every partition, and no backlog."""
    start_postgres()  # Does nothing if it runs.
    started = time.monotonic()
    with EventHubProducerClient.from_connection_string(
        EMULATOR_CONNECTION_STRING, eventhub_name=EVENT_HUB
    ) as producer:
        ends = {
            partition: end["last_enqueued_sequence_number"]
            for partition, end in partition_ends(producer).items()
            if not end["is_empty"]
        }
    for name, group in ((NAME, CONSUMER_GROUP), (ALERTING, ALERTING_CONSUMER_GROUP)):
        host = emulator_host(name)
        left = started + CAUGHT_UP_SECONDS - time.monotonic()
        wait_for(
            f"{name} has caught up",
            # KEDA's own number too: it can be older than the checkpoints.
            lambda g=group, h=host, n=name: checkpoints(g, h) == ends and lag(n, g) == 0,
            left,
        )
    print(f"both consumers had caught up after {time.monotonic() - started:.0f} s")
    yield
