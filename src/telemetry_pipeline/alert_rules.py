"""When an alert opens and closes. Pure logic, without a database or a clock.

Messages are judged as they arrive. One that arrives after a newer message of the same
boot, or that belongs to an earlier boot, shows that the device is alive, and changes
nothing else. ADR 004 explains the rules and their limits.
"""

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from uuid import UUID

from telemetry_core.models import ValidMessage
from telemetry_pipeline.storage import Received

# Above this level, ventilation is probably insufficient. It is not a health limit.
CO2_OPEN_ABOVE = 1000.0
# Clearly lower, so that values near the limit do not open and close alerts repeatedly.
CO2_CLOSE_BELOW = 800.0
CO2_HOLD = timedelta(minutes=10)
# With a longer pause between two messages, nobody knows what the level was meanwhile.
MAX_SAMPLE_GAP = timedelta(minutes=2)

# Messages can be this late. A boot that was replaced longer ago than this and still
# sends is not late, but the boot that is really running.
MAX_LATENESS = timedelta(minutes=15)
# Lateness and one interval, 910 seconds, and a margin for reboots and interruptions.
OFFLINE_AFTER = timedelta(minutes=20)
# A shorter pause in the watching does not matter: the events of the pause are read
# before anything is decided, and 910 + 180 seconds is still less than OFFLINE_AFTER.
MAX_INTERRUPTION = timedelta(minutes=3)

# Only limits the size of a row if a device invents boots.
_MAX_SUPERSEDED_BOOTS = 100

CO2_HIGH = "co2_high"
OFFLINE = "offline"
OPENED = "opened"
CLOSED = "closed"
RECOVERED = "recovered"
DECOMMISSIONED = "decommissioned"


@dataclass(slots=True)
class DeviceState:
    """What must be remembered about one device. A row in alert_devices."""

    device_id: str
    event_hub: str
    partition_id: str
    last_seen_at: datetime
    boot_id: UUID
    sequence_number: int
    measured_at: datetime
    monitored: bool = True
    superseded_boots: dict[str, str] = field(default_factory=dict)
    co2_run_since: datetime | None = None
    co2_open: bool = False
    co2_episode: int = 0
    offline_open: bool = False
    offline_episode: int = 0


@dataclass(frozen=True, slots=True)
class Transition:
    """An alert that opened or closed. A row in alert_transitions."""

    device_id: str
    alert_type: str
    episode: int
    transition: str
    close_reason: str | None
    triggered_at: datetime
    condition_since: datetime | None = None
    boot_id: UUID | None = None
    sequence_number: int | None = None
    measured_at: datetime | None = None
    co2: float | None = None


def apply_event(
    state: DeviceState | None, received: Received
) -> tuple[DeviceState | None, list[Transition]]:
    """Apply the next event of a device in its partition. May change the state in place.

    The event must have an authenticated identity. A device is monitored from its first
    valid message, but after that every event counts as a sign of life: a device that
    sends rejected data is connected, and the data itself is in dead_letters.
    """
    source, message = received.source, received.verdict
    valid = isinstance(message, ValidMessage)
    if state is None:
        if not valid:
            return None, []
        # As if the message before this one had just been handled.
        state = DeviceState(
            device_id=message.device_id,
            event_hub=source.event_hub,
            partition_id=source.partition_id,
            last_seen_at=source.enqueued_at,
            boot_id=message.boot_id,
            sequence_number=message.sequence_number - 1,
            measured_at=message.measured_at,
        )
    elif not state.monitored:
        if not valid:
            return state, []
        state.monitored = True

    state.event_hub, state.partition_id = source.event_hub, source.partition_id
    state.last_seen_at = max(state.last_seen_at, source.enqueued_at)
    transitions = []
    if state.offline_open:
        transitions.append(close_offline(state, source.enqueued_at, RECOVERED))
    if valid and _is_in_order(state, message, source.enqueued_at):
        transitions += _apply_co2(state, message, source.enqueued_at)
    return state, transitions


def _is_in_order(
    state: DeviceState, message: ValidMessage, enqueued_at: datetime
) -> bool:
    """Whether this is the newest message so far. If so, it becomes the current one.

    A boot id is random, and the clock can be wrong after a reboot, so the boots are
    ordered by arrival. If that guess is wrong, the running boot counts as superseded.
    Forgetting it after MAX_LATENESS makes it the current boot again.
    """
    state.superseded_boots = {
        boot: since
        for boot, since in state.superseded_boots.items()
        if enqueued_at - datetime.fromisoformat(since) <= MAX_LATENESS
    }
    if message.boot_id == state.boot_id:
        if message.sequence_number <= state.sequence_number:
            return False
    elif str(message.boot_id) in state.superseded_boots:
        return False
    else:
        boots = [
            *state.superseded_boots.items(),
            (str(state.boot_id), enqueued_at.isoformat()),
        ]
        state.superseded_boots = dict(boots[-_MAX_SUPERSEDED_BOOTS:])
        state.boot_id = message.boot_id
    state.sequence_number = message.sequence_number
    return True


def _apply_co2(
    state: DeviceState, message: ValidMessage, enqueued_at: datetime
) -> list[Transition]:
    co2, measured_at = message.measurements.co2, message.measured_at
    # Also negative or zero, if the device's clock was corrected or stands still.
    gap = measured_at - state.measured_at
    state.measured_at = measured_at

    changing = co2 < CO2_CLOSE_BELOW if state.co2_open else co2 > CO2_OPEN_ABOVE
    if not changing:
        state.co2_run_since = None
        return []
    if state.co2_run_since is None or not timedelta(0) < gap <= MAX_SAMPLE_GAP:
        state.co2_run_since = measured_at
        return []
    if measured_at - state.co2_run_since < CO2_HOLD:
        return []

    if not state.co2_open:
        state.co2_episode += 1
    transition = Transition(
        device_id=state.device_id,
        alert_type=CO2_HIGH,
        episode=state.co2_episode,
        transition=CLOSED if state.co2_open else OPENED,
        close_reason=RECOVERED if state.co2_open else None,
        triggered_at=enqueued_at,
        condition_since=state.co2_run_since,
        boot_id=message.boot_id,
        sequence_number=message.sequence_number,
        measured_at=measured_at,
        co2=co2,
    )
    state.co2_open = not state.co2_open
    state.co2_run_since = None
    return [transition]


def silent_since(state: DeviceState, watched_from: datetime) -> datetime:
    """Silence from before the partition was watched does not count."""
    return max(state.last_seen_at, watched_from)


def open_offline(state: DeviceState, watched_from: datetime) -> Transition:
    state.offline_open = True
    state.offline_episode += 1
    return Transition(
        device_id=state.device_id,
        alert_type=OFFLINE,
        episode=state.offline_episode,
        transition=OPENED,
        close_reason=None,
        triggered_at=silent_since(state, watched_from) + OFFLINE_AFTER,
        condition_since=state.last_seen_at,
    )


def close_offline(state: DeviceState, at: datetime, reason: str) -> Transition:
    state.offline_open = False
    return Transition(
        device_id=state.device_id,
        alert_type=OFFLINE,
        episode=state.offline_episode,
        transition=CLOSED,
        close_reason=reason,
        triggered_at=at,
    )


def decommission(state: DeviceState, at: datetime) -> list[Transition]:
    """Close what is open and stop monitoring, until the device sends again."""
    transitions = []
    if state.offline_open:
        transitions.append(close_offline(state, at, DECOMMISSIONED))
    if state.co2_open:
        state.co2_open = False
        transitions.append(
            Transition(
                device_id=state.device_id,
                alert_type=CO2_HIGH,
                episode=state.co2_episode,
                transition=CLOSED,
                close_reason=DECOMMISSIONED,
                triggered_at=at,
            )
        )
    state.co2_run_since = None
    state.monitored = False
    return transitions
