"""Message format v1, exactly as sent by the device.

Platform fields such as enqueued_at and processed_at are deliberately absent:
the device does not know them and must not be able to set them.
"""

import re
from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
)

# datetime.fromisoformat also accepts week dates, arbitrary separators and other
# variants. The wire format is limited to the common ISO 8601 profile.
_TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?"
    r"(Z|[+-][0-9]{2}:[0-9]{2})"
)


def _parse_timestamp(value: object) -> object:
    if not isinstance(value, str):
        return value  # Strict datetime validation handles every other type.
    if not _TIMESTAMP.fullmatch(value):
        raise ValueError("expected YYYY-MM-DDTHH:MM:SS with an explicit timezone")
    return datetime.fromisoformat(value)


def _to_utc(value: datetime) -> datetime:
    try:
        return value.astimezone(UTC)
    except OverflowError as exc:
        # For example 0001-01-01T00:00:00+05:00, which is before year 1 in UTC.
        raise ValueError("timestamp cannot be represented in UTC") from exc


UtcTimestamp = Annotated[
    AwareDatetime, BeforeValidator(_parse_timestamp), AfterValidator(_to_utc)
]


# Largest value that fits a signed 64-bit database column.
MAX_SEQUENCE_NUMBER = 2**63 - 1


# Also the only form in which the API accepts a device id.
DeviceId = Annotated[str, Field(pattern=r"^[a-z0-9-]{3,64}$")]


class _StrictModel(BaseModel):
    model_config = ConfigDict(
        strict=True, extra="forbid", frozen=True, allow_inf_nan=False
    )


class Measurements(_StrictModel):
    temperature: Annotated[float, Field(ge=-40, le=85)]  # °C
    humidity: Annotated[float, Field(ge=0, le=100)]  # %RH
    co2: Annotated[float, Field(ge=0, le=40_000)]  # ppm


class ValidMessage(_StrictModel):
    # Not Literal[1]: pydantic would accept true and 1.0, which equal 1 in Python.
    schema_version: Annotated[int, Field(ge=1, le=1)]
    device_id: DeviceId
    # JSON has no UUID type, so this field must be parsed from a string.
    boot_id: Annotated[UUID, Field(strict=False)]
    sequence_number: Annotated[int, Field(ge=1, le=MAX_SEQUENCE_NUMBER)]
    measured_at: UtcTimestamp
    measurements: Measurements
