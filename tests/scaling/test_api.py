"""The API in the local kind cluster. Run with `make test-scaling`."""

import json
import re
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from api_access import Client
from database_access import connect_as, docker, start_postgres
from test_scaling import kubectl, run, wait_for

from telemetry_pipeline.settings import DatabaseRole

pytestmark = pytest.mark.integration

API = "telemetry-api"
SCRIPT = Path(__file__).resolve().parents[2] / "scripts/local_issuer.py"


def api_pods() -> dict[str, dict[str, Any]]:
    selector = f"app.kubernetes.io/instance={API}"
    listed = json.loads(kubectl("get", "pods", "-l", selector, "--output", "json"))
    return {
        pod["metadata"]["name"]: pod
        for pod in listed["items"]
        if "deletionTimestamp" not in pod["metadata"]
    }


def restarts() -> dict[str, int]:
    return {
        name: status["restartCount"]
        for name, pod in api_pods().items()
        for status in pod["status"]["containerStatuses"]
    }


def ready_addresses() -> int:
    """How many pods the Service sends requests to."""
    selector = f"kubernetes.io/service-name={API}"
    listed = json.loads(kubectl("get", "endpointslices", "-l", selector, "-o", "json"))
    return sum(
        endpoint["conditions"]["ready"]
        for item in listed["items"]
        for endpoint in item["endpoints"]
    )


@contextmanager
def forward(pod: str, token: str) -> Iterator[Client]:
    """A connection to one pod, so that the test knows which one answers."""
    context = ("--context", "kind-telemetry", "--namespace", "telemetry")
    command = ["kubectl", *context, "port-forward", f"pod/{pod}", ":8080"]
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as process:
        try:
            assert process.stdout is not None
            line = process.stdout.readline()
            match = re.search(r"127\.0\.0\.1:(\d+)", line)
            assert match, line
            yield Client(int(match[1]), token)
        finally:
            process.terminate()


def test_api_in_cluster():
    token = run(sys.executable, str(SCRIPT), "token").strip()
    wait_for("both pods are ready", lambda: ready_addresses() == 2, 60)
    first, second = api_pods()
    before = restarts()
    with forward(first, token) as one, forward(second, token) as two:
        clients = (one, two)

        def statuses() -> list[int]:
            """Of a request that needs the database: 404 if it answers, and 503 if not."""
            path = "/api/v1/devices/not-a-device/alerts"
            month = {"from_": "2026-12-01T00:00:00Z", "to": "2026-12-31T00:00:00Z"}
            return [client.get(path, **month).status for client in clients]

        def as_of(client: Client) -> datetime:
            answer = client.get("/api/v1/alerts/open", limit=1)
            assert answer.status == 200
            return datetime.fromisoformat(answer.body["as_of"])

        # Up to a minute after a deployment, because `make deploy` rotates the key.
        wait_for("both pods accept the token", lambda: statuses() == [404, 404], 90)
        assert Client(one.port).get("/api/v1/devices").status == 401
        for name in (first, second):
            command = ("cat", "/sys/fs/cgroup/memory.current")
            used = int(kubectl("exec", name, "--", *command)) / 2**20
            print(f"{name}: {used:.0f} MiB")
        with connect_as(DatabaseRole.MIGRATOR) as connection:
            [(connections,)] = connection.execute(
                "SELECT count(*) FROM pg_stat_activity WHERE usename = 'telemetry_api'"
            )
        # Per pod at most 2 for requests, and 1 while the lists are refreshed.
        assert 2 <= connections <= 6
        ages = [(datetime.now(UTC) - as_of(client)).total_seconds() for client in clients]
        print("age of the lists:", [f"{age:.0f} s" for age in ages])
        assert max(ages) < 20

        docker("stop")
        try:
            assert statuses() == [503, 503]
            during = [as_of(client) for client in clients]
            time.sleep(45)  # The liveness probe would restart a pod after 30.
            assert statuses() == [503, 503]
            assert [as_of(client) for client in clients] == during  # Old, but there.
            assert ready_addresses() == 2
            assert restarts() == before
        finally:
            start_postgres()
        started = time.monotonic()
        wait_for("both pods work again", lambda: statuses() == [404, 404], 15)
        print(f"both work again after {time.monotonic() - started:.0f} s")
        wait_for(
            "both lists are refreshed",
            lambda: all(as_of(c) > old for c, old in zip(clients, during, strict=True)),
            30,
        )
    assert restarts() == before
    print("no pod restarted or left the Service")


def test_a_pod_that_starts_during_an_outage_is_not_ready():
    """It has no lists to serve, so the Service must not send it requests."""
    token = run(sys.executable, str(SCRIPT), "token").strip()
    wait_for("both pods are ready", lambda: ready_addresses() == 2, 60)
    old = set(api_pods())
    docker("stop")
    try:
        kubectl("delete", "pod", min(old), "--wait=false")

        def started() -> list[str]:
            return [
                name
                for name, pod in api_pods().items()
                if name not in old and pod["status"]["phase"] == "Running"
            ]

        wait_for("the new pod runs", lambda: len(started()) == 1, 60)
        [new] = started()
        with forward(new, token) as client:
            wait_for("it answers", lambda: answers(client), 30)
            time.sleep(40)  # The liveness probe would restart it after 30.
            assert client.get("/health/ready").status == 503
            answer = client.get("/api/v1/devices")
            assert answer.status == 503
            assert answer.headers["retry-after"] == "5"
        assert ready_addresses() == 1  # Only the old one.
        assert restarts()[new] == 0
    finally:
        start_postgres()
    wait_for("both pods are ready", lambda: ready_addresses() == 2, 60)
    assert restarts()[new] == 0
    print("the new pod was not ready during the outage, and then became ready by itself")


def answers(client: Client) -> bool:
    try:
        return client.get("/health/live").status == 200
    except OSError:
        return False
