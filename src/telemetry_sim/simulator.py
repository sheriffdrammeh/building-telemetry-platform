"""Many sensors on one simulated clock, producing an ordered message stream."""

import json
import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import pairwise

from telemetry_sim.faults import ConfigError, Fault, FaultConfig, inject, plan_faults
from telemetry_sim.scenarios import Episode, Scenario, ScenarioConfig, plan_scenarios
from telemetry_sim.sensor import Sensor

MAX_SENSORS = 1000
DEFAULT_INTERVAL = 10
DEFAULT_START = datetime(2026, 12, 22, 8, 0, tzinfo=UTC)


@dataclass(frozen=True, slots=True)
class Envelope:
    authenticated_device_id: str
    injected_fault: Fault  # Test metadata. The platform must never read this.
    payload: str
    sent_at: datetime


@dataclass(frozen=True)
class RunResult:
    lines: list[Envelope]
    # Test metadata, never written to the output: when each sensor went silent.
    silence_events: dict[str, datetime]
    # The answer key of the scenarios. Never written to the output either.
    episodes: list[Episode]


def run(
    *,
    sensors: int,
    seed: int,
    duration: int,
    interval: int = DEFAULT_INTERVAL,
    start: datetime = DEFAULT_START,
    faults: FaultConfig | None = None,
    scenarios: ScenarioConfig | None = None,
) -> RunResult:
    """Simulate all sensors. Durations and intervals are in whole seconds.

    Raises ConfigError if the arguments are invalid or the faults do not fit.
    """
    faults = faults or {}
    start = _check_arguments(sensors, seed, duration, interval, start, faults)

    # Only for faults. Each sensor has its own generators, so that faults and the
    # number of sensors do not change the underlying sensor data.
    fault_rng = random.Random(f"{seed}:faults")
    ticks = -(-duration // interval)  # Rounded up: every tick before the end.
    step = timedelta(seconds=interval)
    plan = plan_faults(faults, sensors, ticks, fault_rng)
    scenario_plan = plan_scenarios(
        scenarios or {}, sensors, ticks, interval, seed, plan.silent_from
    )
    device_ids = [f"sensor-{number:04d}" for number in range(1, sensors + 1)]
    fleet = [Sensor(device_id, interval, seed) for device_id in device_ids]

    # Sort key (sent_at, device id, emission order), followed by the envelope.
    # The emission order is unique, so envelopes are never compared.
    emitted: list[tuple[datetime, str, int, Envelope]] = []

    def emit(device_id: str, fault: Fault, payload: str, sent_at: datetime) -> None:
        envelope = Envelope(device_id, fault, payload, sent_at)
        emitted.append((sent_at, device_id, len(emitted), envelope))

    for tick in range(ticks):
        now = start + tick * step
        for index, sensor in enumerate(fleet):
            if tick >= plan.silent_from.get(index, ticks):
                continue

            fault = plan.message_faults.get((index, tick), Fault.NONE)
            if (index, tick) in plan.reboots:
                sensor.reboot()
                fault = Fault.REBOOT

            message = sensor.next_message(now)
            if tick in scenario_plan.co2.get(index, ()):
                message["measurements"]["co2"] = scenario_plan.co2[index][tick]
            sent_at = inject(fault, message, now, step, device_ids, fault_rng)
            payload = json.dumps(message, separators=(",", ":"))

            if tick in scenario_plan.offline.get(index, ()):
                # Measured and numbered, but never sent. The other messages, and the
                # random choices for them, are therefore the same as without the episode.
                if fault is Fault.DUPLICATE:
                    fault_rng.randint(1, 60)
                continue

            if fault is Fault.DUPLICATE:
                emit(sensor.device_id, Fault.NONE, payload, sent_at)
                sent_at += timedelta(seconds=fault_rng.randint(1, 60))
            emit(sensor.device_id, fault, payload, sent_at)

    emitted.sort()
    episodes = [
        Episode(
            device_ids[index],
            Scenario.OFFLINE,
            # Late messages can arrive during the silence, and shorten it.
            *_longest_silence([line[0] for line in emitted if line[1] == device_ids[index]]),
        )
        for index in sorted(scenario_plan.offline)
    ] + [
        Episode(
            device_ids[index],
            Scenario.HIGH_CO2,
            start + high[0] * step,
            start + high[-1] * step,
        )
        for index, high in sorted(scenario_plan.high.items())
    ]
    return RunResult(
        lines=[envelope for *_, envelope in emitted],
        silence_events={
            device_ids[index]: start + tick * step
            for index, tick in sorted(plan.silent_from.items())
        },
        episodes=episodes,
    )


def _longest_silence(times: list[datetime]) -> tuple[datetime, datetime]:
    return max(pairwise(times), key=lambda pair: pair[1] - pair[0])


def _check_arguments(
    sensors: int,
    seed: int,
    duration: int,
    interval: int,
    start: datetime,
    faults: FaultConfig,
) -> datetime:
    """Return the start time in UTC, or raise ConfigError."""
    if not 1 <= sensors <= MAX_SENSORS:
        raise ConfigError(f"sensors must be between 1 and {MAX_SENSORS}, got {sensors}")
    if seed < 0:
        raise ConfigError(f"seed must not be negative, got {seed}")
    if duration < 1:
        raise ConfigError(f"duration must be at least 1 second, got {duration}")
    if interval < 1:
        raise ConfigError(f"interval must be at least 1 second, got {interval}")
    if Fault.SPOOFED_IDENTITY in faults and sensors < 2:
        raise ConfigError("spoofed_identity needs at least 2 sensors")
    if start.utcoffset() is None:
        raise ConfigError("start must have an explicit timezone, such as Z")
    if start.microsecond:
        raise ConfigError("start must be a whole second")
    try:
        start = start.astimezone(UTC)
        # The latest possible timestamp is clock_ahead, one hour past the end.
        start + timedelta(seconds=duration, hours=1)
    except OverflowError as exc:
        raise ConfigError("the simulated period is outside the supported dates") from exc
    return start
