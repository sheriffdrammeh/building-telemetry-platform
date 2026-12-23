"""One simulated sensor: its boot state and believable room measurements.

Office hours are evaluated in UTC: 08:00-17:00, Monday to Friday. That is
09:00-18:00 in Stockholm in winter.

Each sensor has its own random generators, derived from the seed and its device
id. Its data therefore does not depend on other sensors or on injected faults,
and a reboot does not change its measurements.
"""

import math
import random
from datetime import datetime
from typing import Any
from uuid import UUID

_OUTDOOR_CO2 = 420.0
_CO2_TIME_CONSTANT = 1800  # Seconds to cover about 63% of the way to the target.
_OCCUPANCY_PERIOD = 1800  # Average seconds between occupancy decisions.


def format_timestamp(value: datetime) -> str:
    """Format a UTC datetime as, for example, 2026-12-22T08:00:10Z."""
    return value.replace(tzinfo=None).isoformat() + "Z"


class Sensor:
    def __init__(self, device_id: str, interval: int, seed: int) -> None:
        self.device_id = device_id
        self._rng = random.Random(f"{seed}:{device_id}:measurements")
        self._boot_rng = random.Random(f"{seed}:{device_id}:boots")

        self._base_temperature = self._rng.uniform(19, 23)
        self._base_humidity = self._rng.uniform(35, 50)
        self._occupied_co2 = self._rng.uniform(800, 1400)

        self._temperature_drift = 0.0
        self._humidity_drift = 0.0
        self._co2 = _OUTDOOR_CO2
        self._occupied: bool | None = None  # Decided at the first measurement.

        self._co2_step = 1 - math.exp(-interval / _CO2_TIME_CONSTANT)
        self._occupancy_change = interval / _OCCUPANCY_PERIOD
        self.reboot()

    def reboot(self) -> None:
        """Start a new boot. The room itself is unaffected."""
        self._boot_id = str(UUID(int=self._boot_rng.getrandbits(128), version=4))
        self._sequence_number = 0

    def next_message(self, now: datetime) -> dict[str, Any]:
        """Measure the room and return the device message, in fixed field order."""
        self._sequence_number += 1
        return {
            "schema_version": 1,
            "device_id": self.device_id,
            "boot_id": self._boot_id,
            "sequence_number": self._sequence_number,
            "measured_at": format_timestamp(now),
            "measurements": self._measure(now),
        }

    def _measure(self, now: datetime) -> dict[str, float]:
        # Each drift is bounded by step / (1 - 0.98), so no clamping is needed:
        # at most 2.5 degrees for temperature and 10 %RH for humidity.
        rng = self._rng
        self._temperature_drift = self._temperature_drift * 0.98 + rng.uniform(-0.05, 0.05)
        self._humidity_drift = self._humidity_drift * 0.98 + rng.uniform(-0.2, 0.2)

        # CO2 moves between the outdoor level and this room's occupied level.
        self._update_occupancy(now)
        target = self._occupied_co2 if self._occupied else _OUTDOOR_CO2
        self._co2 += (target - self._co2) * self._co2_step

        # Coldest at 03:00 and warmest at 15:00.
        daily = math.sin(2 * math.pi * (now.hour + now.minute / 60 - 9) / 24)
        return {
            "temperature": round(self._base_temperature + daily + self._temperature_drift, 2),
            "humidity": round(self._base_humidity + self._humidity_drift, 2),
            "co2": round(self._co2 + rng.uniform(-3, 3)),
        }

    def _update_occupancy(self, now: datetime) -> None:
        # Deciding only now and then gives varied arrival, break and leaving times.
        if self._occupied is None or self._rng.random() < self._occupancy_change:
            office_hours = now.weekday() < 5 and 8 <= now.hour < 17
            self._occupied = self._rng.random() < (0.8 if office_hours else 0.02)
