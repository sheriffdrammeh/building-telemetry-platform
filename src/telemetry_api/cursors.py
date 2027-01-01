"""Where the next page starts. Not signed, because it is not trusted.

A cursor holds a position in the order of the rows, and nothing else. The device, the time
range and the rights come from each request. A query adds the position as one more
condition, so a changed cursor can only leave out rows that the same request without a
cursor would return.
"""

import base64
from datetime import datetime
from typing import Annotated, Any
from uuid import UUID

from pydantic import Field, TypeAdapter

from telemetry_core.models import MAX_SEQUENCE_NUMBER, DeviceId, UtcTimestamp

MAX_LENGTH = 200

_BigInt = Annotated[int, Field(ge=0, le=MAX_SEQUENCE_NUMBER)]

type DevicePosition = tuple[str]
type MeasurementPosition = tuple[datetime, int, UUID]
type AlertPosition = tuple[datetime, int]

DEVICES: TypeAdapter[DevicePosition] = TypeAdapter(tuple[DeviceId])
MEASUREMENTS: TypeAdapter[MeasurementPosition] = TypeAdapter(
    tuple[UtcTimestamp, _BigInt, UUID]
)
ALERTS: TypeAdapter[AlertPosition] = TypeAdapter(tuple[UtcTimestamp, _BigInt])


class InvalidCursor(Exception):
    """The cursor was not made by this API for this kind of list."""


def encode[T](kind: TypeAdapter[T], position: T) -> str:
    return base64.urlsafe_b64encode(kind.dump_json(position)).decode().rstrip("=")


def decode[T](kind: TypeAdapter[T], text: str | None) -> T | None:
    if text is None:
        return None
    try:
        padded = text + "=" * (-len(text) % 4)
        raw: Any = base64.b64decode(padded, altchars=b"-_", validate=True)
        return kind.validate_json(raw)
    except ValueError:  # Also pydantic's ValidationError.
        raise InvalidCursor from None
