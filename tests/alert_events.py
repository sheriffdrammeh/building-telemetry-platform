"""Build received events for the alerting tests. Times are in seconds from a start."""

import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from uuid import UUID

from telemetry_core.models import Measurements, ValidMessage
from telemetry_pipeline import alert_rules
from telemetry_pipeline.alert_rules import DeviceState, Transition
from telemetry_pipeline.storage import Received, Refusal, Source

START = datetime(2026, 12, 28, 8, 0, tzinfo=UTC)


def at(seconds: float) -> datetime:
    return START + timedelta(seconds=seconds)


class Partition:
    """Numbers the events of one partition, with names that no other test uses."""

    def __init__(self) -> None:
        name = uuid.uuid4().hex[:12]
        self.event_hub = f"test-{name}"
        self.device_id = f"device-{name}"
        self.boot_id = uuid.uuid4()
        self.sent = 0

    def event(
        self,
        measured: float,
        co2: float = 600,
        *,
        enqueued: float | None = None,
        boot: UUID | None = None,
        number: int | None = None,
        device_id: str | None = None,
        rejected: bool = False,
    ) -> Received:
        """By default sent at once, and numbered like a message every 10 seconds."""
        enqueued = measured if enqueued is None else enqueued
        device_id = device_id or self.device_id
        self.sent += 1
        source = Source(
            *("localhost", self.event_hub, "0", str(self.sent), self.sent),
            enqueued_at=at(enqueued),
        )
        verdict = (
            Refusal("invalid_json", "test")
            if rejected
            else ValidMessage(
                schema_version=1,
                device_id=device_id,
                boot_id=boot or self.boot_id,
                sequence_number=int(measured) // 10 + 1 if number is None else number,
                measured_at=at(measured).isoformat(),  # type: ignore[arg-type]
                measurements=Measurements(temperature=21.0, humidity=45.0, co2=float(co2)),
            )
        )
        return Received(source, b"", device_id, verdict)

    def series(self, start: int, end: int, co2: float) -> list[Received]:
        """A message every 10 seconds, including both ends."""
        return [self.event(second, co2) for second in range(start, end + 1, 10)]


def apply(
    events: Sequence[Received], state: DeviceState | None = None
) -> tuple[DeviceState, list[Transition]]:
    transitions = []
    for event in events:
        state, changes = alert_rules.apply_event(state, event)
        transitions += changes
    assert state is not None
    return state, transitions


def names(transitions: Sequence[Transition]) -> list[tuple[str, int, str]]:
    return [(item.alert_type, item.episode, item.transition) for item in transitions]
