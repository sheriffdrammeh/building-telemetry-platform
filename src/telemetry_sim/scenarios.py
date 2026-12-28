"""Optional episodes with a known answer: a sensor that is offline, a room with high CO2.

Unlike the fault "silent", an offline episode ends. Each scenario has its own random
stream, so that it changes neither the faults nor the underlying sensor data. Without a
scenario, the output is exactly what it was before scenarios existed.

The answer key is written to a file of its own, never to the messages. The platform must
not see it.
"""

import json
import random
import re
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import TextIO

from telemetry_sim.faults import ConfigError
from telemetry_sim.sensor import format_timestamp

# An episode never touches the first or the last minutes, so that every sensor is seen
# before it starts and after it ends.
_MARGIN_SECONDS = 5 * 60
_OFFLINE_SECONDS = (45 * 60, 60 * 60)
_HIGH_SECONDS = (20 * 60, 40 * 60)
_RECOVERY_SECONDS = 15 * 60


class Scenario(StrEnum):
    """The values are also the alert types in the answer key."""

    OFFLINE = "offline"
    HIGH_CO2 = "co2_high"


type ScenarioConfig = Mapping[Scenario, int]


def parse_scenarios(arguments: Iterable[str]) -> dict[Scenario, int]:
    """Parse TYPE=COUNT, such as offline=2x. Each sensor gets at most one episode."""
    config: dict[Scenario, int] = {}
    for argument in arguments:
        name, _, amount = argument.partition("=")
        if name not in list(Scenario):
            known = ", ".join(Scenario)
            raise ConfigError(f"unknown scenario {name!r}; choose from {known}")
        if name in config:
            raise ConfigError(f"scenario {name} is configured twice")
        if not re.fullmatch(r"[0-9]{1,4}x", amount):
            raise ConfigError(
                f"invalid amount in {argument!r}; use a count such as {name}=2x"
            )
        config[Scenario(name)] = int(amount[:-1])
    return config


@dataclass(frozen=True, slots=True)
class Episode:
    """One line of the answer key.

    offline: from the last message before the silence to the first one after it, as sent.
    co2_high: from the first to the last high measurement.
    """

    device_id: str
    scenario: Scenario
    start: datetime
    end: datetime


@dataclass(frozen=True)
class ScenarioPlan:
    offline: dict[int, range] = field(default_factory=dict)  # Sensor index to ticks.
    # CO2 values that replace the normal ones, per sensor index and tick.
    co2: dict[int, dict[int, int]] = field(default_factory=dict)
    high: dict[int, range] = field(default_factory=dict)


def plan_scenarios(
    config: ScenarioConfig,
    sensors: int,
    ticks: int,
    interval: int,
    seed: int,
    unavailable: Collection[int],
) -> ScenarioPlan:
    """Choose sensors and times. `unavailable` are the sensors that go silent for good."""
    available = [sensor for sensor in range(sensors) if sensor not in unavailable]

    def choose(
        scenario: Scenario, longest: int, rng: random.Random, taken: Collection[int] = ()
    ) -> list[int]:
        count = config.get(scenario, 0)
        needed = longest + 2 * _MARGIN_SECONDS + interval
        if count and ticks * interval < needed:
            raise ConfigError(f"{scenario} needs a duration of at least {needed} seconds")
        # The whole order is drawn, so that skipping a sensor does not change the rest.
        order = rng.sample(available, len(available))
        chosen = [sensor for sensor in order if sensor not in taken][:count]
        if len(chosen) < count:
            raise ConfigError(
                f"cannot plan {count} x {scenario}: only {len(chosen)} sensors are left"
            )
        return chosen

    def place(length: int, rng: random.Random) -> int:
        margin = -(-_MARGIN_SECONDS // interval)
        return rng.randint(margin, ticks - margin - length)

    offline: dict[int, range] = {}
    rng = random.Random(f"{seed}:offline")
    for sensor in choose(Scenario.OFFLINE, _OFFLINE_SECONDS[1], rng):
        length = rng.randint(*_OFFLINE_SECONDS) // interval
        start = place(length, rng)
        offline[sensor] = range(start, start + length)

    high: dict[int, range] = {}
    co2: dict[int, dict[int, int]] = {}
    rng = random.Random(f"{seed}:high_co2")
    longest = _HIGH_SECONDS[1] + _RECOVERY_SECONDS
    for sensor in choose(Scenario.HIGH_CO2, longest, rng, offline):
        length = rng.randint(*_HIGH_SECONDS) // interval
        recovery = _RECOVERY_SECONDS // interval
        start = place(length + recovery, rng)
        end = start + length
        level, low = rng.uniform(1200, 1800), rng.uniform(450, 700)
        high[sensor] = range(start, end)
        co2[sensor] = {
            tick: round((level if tick < end else low) + rng.uniform(-20, 20))
            for tick in range(start, end + recovery)
        }
    return ScenarioPlan(offline, co2, high)


def write_answer_key(episodes: Iterable[Episode], stream: TextIO) -> None:
    """One JSON object per line."""
    for episode in episodes:
        line = {
            "device_id": episode.device_id,
            "alert_type": episode.scenario.value,
            "start": format_timestamp(episode.start),
            "end": format_timestamp(episode.end),
        }
        stream.write(json.dumps(line) + "\n")
