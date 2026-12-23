"""Fault injection, kept separate from normal message generation.

All fault positions are planned before the first message is generated. That makes
exact counts possible and guarantees at most one fault per message.
"""

import math
import random
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any

from telemetry_sim.sensor import format_timestamp


class ConfigError(ValueError):
    """The requested simulation is invalid or cannot be carried out."""


class Fault(StrEnum):
    NONE = "none"
    # Sensor events
    REBOOT = "reboot"
    SILENT = "silent"  # Never written as injected_fault: it produces no line.
    # Message faults
    DUPLICATE = "duplicate"
    OUT_OF_ORDER = "out_of_order"
    DELAYED = "delayed"
    OUT_OF_RANGE = "out_of_range"
    SPOOFED_IDENTITY = "spoofed_identity"
    CLOCK_AHEAD = "clock_ahead"


# A fixed order, so that the order of --fault arguments does not matter.
MESSAGE_FAULTS = (
    Fault.OUT_OF_ORDER,
    Fault.DUPLICATE,
    Fault.DELAYED,
    Fault.OUT_OF_RANGE,
    Fault.SPOOFED_IDENTITY,
    Fault.CLOCK_AHEAD,
)

_OUT_OF_RANGE_VALUES = (
    ("temperature", -55.0),
    ("temperature", 125.0),
    ("humidity", -5.0),
    ("humidity", 120.0),
    ("co2", -100),
    ("co2", 50_000),
)


@dataclass(frozen=True)
class Rate:
    """Probability of a fault at each eligible opportunity."""

    value: float

    def __post_init__(self) -> None:
        if not 0 <= self.value <= 1:
            raise ConfigError(f"a rate must be between 0 and 1, got {self.value}")


@dataclass(frozen=True)
class Count:
    """Exact number of faults in the whole run."""

    value: int

    def __post_init__(self) -> None:
        if self.value < 0:
            raise ConfigError(f"a count must not be negative, got {self.value}")


type FaultConfig = Mapping[Fault, Rate | Count]
type Position = tuple[int, int]  # (sensor index, tick)


def parse_faults(arguments: Iterable[str]) -> dict[Fault, Rate | Count]:
    """Parse TYPE=RATE (duplicate=0.01) and TYPE=COUNT (duplicate=5x)."""
    config: dict[Fault, Rate | Count] = {}
    for argument in arguments:
        name, _, amount = argument.partition("=")
        if name not in (Fault.SILENT, Fault.REBOOT, *MESSAGE_FAULTS):
            known = ", ".join(fault for fault in Fault if fault is not Fault.NONE)
            raise ConfigError(f"unknown fault type {name!r}; choose from {known}")
        fault = Fault(name)
        if fault in config:
            raise ConfigError(f"{fault} is configured twice; give one rate or one count")

        if re.fullmatch(r"[0-9]{1,9}x", amount):
            config[fault] = Count(int(amount[:-1]))
        elif re.fullmatch(r"[0-9]*\.[0-9]+", amount):
            config[fault] = Rate(float(amount))
        else:
            # A bare "1" is rejected: it could mean every message or one message.
            raise ConfigError(
                f"invalid amount in {argument!r}; use a decimal such as {fault}=0.01 "
                f"for a rate or {fault}=5x for a count"
            )
    return config


@dataclass(frozen=True)
class FaultPlan:
    silent_from: dict[int, int]  # Sensor index to its first silent tick.
    reboots: set[Position]
    message_faults: dict[Position, Fault]


def plan_faults(
    config: FaultConfig, sensors: int, ticks: int, rng: random.Random
) -> FaultPlan:
    """Choose every fault position.

    Sensor events are never placed on a sensor's first tick: a sensor must have
    been running before it can reboot or go silent.
    """
    silent_from = _plan_silence(config.get(Fault.SILENT), sensors, ticks, rng)
    active_ticks = [silent_from.get(sensor, ticks) for sensor in range(sensors)]
    reboots = _plan_reboots(config.get(Fault.REBOOT), active_ticks, rng)
    message_faults = _plan_message_faults(config, active_ticks, reboots, rng)
    return FaultPlan(silent_from, reboots, message_faults)


def _plan_silence(
    amount: Rate | Count | None, sensors: int, ticks: int, rng: random.Random
) -> dict[int, int]:
    match amount:
        case Count(count):
            # A sensor goes silent at most once.
            _require(Fault.SILENT, count, sensors if ticks > 1 else 0)
            chosen = rng.sample(range(sensors), count)
            return {sensor: rng.randrange(1, ticks) for sensor in chosen}
        case Rate(rate):
            silent_from = {}
            for sensor in range(sensors):
                for tick in range(1, ticks):
                    if rng.random() < rate:
                        silent_from[sensor] = tick
                        break
            return silent_from
    return {}


def _plan_reboots(
    amount: Rate | Count | None, active_ticks: list[int], rng: random.Random
) -> set[Position]:
    if amount is None:
        return set()
    eligible = [
        (sensor, tick)
        for sensor, active in enumerate(active_ticks)
        for tick in range(1, active)
    ]
    if isinstance(amount, Count):
        _require(Fault.REBOOT, amount.value, len(eligible))
        return set(rng.sample(eligible, amount.value))
    return {position for position in eligible if rng.random() < amount.value}


def _plan_message_faults(
    config: FaultConfig,
    active_ticks: list[int],
    reboots: set[Position],
    rng: random.Random,
) -> dict[Position, Fault]:
    counts: dict[Fault, int] = {}
    rates: dict[Fault, float] = {}
    for fault in MESSAGE_FAULTS:
        match config.get(fault):
            case Count(count):
                counts[fault] = count
            case Rate(rate):
                rates[fault] = rate
    if math.fsum(rates.values()) > 1 + 1e-9:
        raise ConfigError("the message fault rates must not add up to more than 1")
    if not counts and not rates:
        return {}

    messages = [
        (sensor, tick)
        for sensor, active in enumerate(active_ticks)
        for tick in range(active)
    ]
    plan: dict[Position, Fault] = {}
    unavailable = set(reboots)

    def can_hold_back(position: Position) -> bool:
        # The next message must exist, belong to the same boot and be sent
        # normally. Otherwise it might not overtake the held-back message.
        sensor, tick = position
        return tick + 1 < active_ticks[sensor] and (sensor, tick + 1) not in unavailable

    def assign(position: Position, fault: Fault) -> None:
        plan[position] = fault
        unavailable.add(position)
        if fault is Fault.OUT_OF_ORDER:
            sensor, tick = position
            unavailable.add((sensor, tick + 1))

    # Exact counts first, starting with the fault that is hardest to place.
    held_back = counts.pop(Fault.OUT_OF_ORDER, 0)
    if held_back:
        placed = 0
        for position in rng.sample(messages, len(messages)):
            if placed == held_back:
                break
            if position not in unavailable and can_hold_back(position):
                assign(position, Fault.OUT_OF_ORDER)
                placed += 1
        _require(Fault.OUT_OF_ORDER, held_back, placed)

    if counts:
        available = [position for position in messages if position not in unavailable]
        _require(" + ".join(counts), sum(counts.values()), len(available))
        chosen = iter(rng.sample(available, sum(counts.values())))
        for fault, count in counts.items():
            for _ in range(count):
                assign(next(chosen), fault)

    # One roll per remaining message, so that every type keeps its exact rate.
    if rates:
        for position in messages:
            if position in unavailable:
                continue
            roll = rng.random()
            for fault, rate in rates.items():
                if roll < rate:
                    if fault is not Fault.OUT_OF_ORDER or can_hold_back(position):
                        assign(position, fault)
                    break
                roll -= rate
    return plan


def _require(what: str, wanted: int, possible: int) -> None:
    if wanted > possible:
        raise ConfigError(
            f"cannot inject {wanted} x {what}: this run only has room for {possible}"
        )


def inject(
    fault: Fault,
    message: dict[str, Any],
    now: datetime,
    interval: timedelta,
    device_ids: list[str],
    rng: random.Random,
) -> datetime:
    """Apply a message fault to the message in place, and return its sent_at.

    A duplicate is an extra line rather than a change, so the simulator makes it.
    """
    match fault:
        case Fault.OUT_OF_ORDER:
            return now + interval + timedelta(seconds=1)
        case Fault.DELAYED:
            return now + timedelta(seconds=rng.randint(60, 15 * 60))
        case Fault.OUT_OF_RANGE:
            name, value = rng.choice(_OUT_OF_RANGE_VALUES)
            message["measurements"][name] = value
        case Fault.SPOOFED_IDENTITY:
            own_id = message["device_id"]
            while message["device_id"] == own_id:
                message["device_id"] = rng.choice(device_ids)
        case Fault.CLOCK_AHEAD:
            ahead = timedelta(seconds=rng.randint(6 * 60, 60 * 60))
            message["measured_at"] = format_timestamp(now + ahead)
    return now
