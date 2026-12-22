"""Pure validation of raw device messages."""

import json
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any, NoReturn
from uuid import UUID

from pydantic import ValidationError

from telemetry_core.models import ValidMessage

MAX_PAYLOAD_BYTES = 4096
MAX_CLOCK_SKEW = timedelta(minutes=5)
SUPPORTED_SCHEMA_VERSION = 1

_MAX_DETAIL_LENGTH = 200
_RANGE_ERROR_TYPES = {"greater_than_equal", "less_than_equal", "finite_number"}


class ReasonCode(StrEnum):
    """Stable rejection codes. Consumers may store and alert on these values."""

    PAYLOAD_TOO_LARGE = "payload_too_large"
    INVALID_JSON = "invalid_json"
    UNSUPPORTED_SCHEMA_VERSION = "unsupported_schema_version"
    SCHEMA_VIOLATION = "schema_violation"
    OUT_OF_RANGE = "out_of_range"
    FUTURE_TIMESTAMP = "future_timestamp"
    IDENTITY_MISMATCH = "identity_mismatch"


@dataclass(frozen=True, slots=True)
class Rejection:
    reason: ReasonCode
    detail: str


def validate(
    raw: bytes, authenticated_device_id: str, now: datetime
) -> ValidMessage | Rejection:
    """Validate a raw device payload without side effects.

    Checks run in this order, and the first failure determines the reason code:

    1. size: payload_too_large
    2. JSON: invalid_json
    3. schema_version: unsupported_schema_version
    4. identity: identity_mismatch
    5. schema: schema_violation
    6. measurement ranges: out_of_range
    7. timestamp: future_timestamp

    Identity comes before all data-quality checks because a mismatch is a
    security signal that must not be hidden by, for example, a bad timestamp.
    A device_id that is missing or not a string is a schema_violation.

    A schema_version that is missing or not an integer is a schema_violation;
    unsupported_schema_version means a well-formed version other than 1.

    Bad input never raises. The caller must supply a timezone-aware `now`;
    a naive value is a programming error, not bad input.
    """
    if len(raw) > MAX_PAYLOAD_BYTES:
        return _reject(
            ReasonCode.PAYLOAD_TOO_LARGE,
            f"{len(raw)} bytes exceeds the limit of {MAX_PAYLOAD_BYTES}",
        )

    try:
        payload = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_constant,
        )
    except (ValueError, RecursionError) as exc:
        return _reject(ReasonCode.INVALID_JSON, str(exc))

    if isinstance(payload, dict):
        version = payload.get("schema_version")
        # type() rather than isinstance(), because bool is a subclass of int.
        if type(version) is int and version != SUPPORTED_SCHEMA_VERSION:
            return _reject(
                ReasonCode.UNSUPPORTED_SCHEMA_VERSION,
                f"schema_version must be {SUPPORTED_SCHEMA_VERSION}",
            )

        device_id = payload.get("device_id")
        if isinstance(device_id, str) and device_id != authenticated_device_id:
            return _reject(
                ReasonCode.IDENTITY_MISMATCH,
                f"payload device_id does not match the authenticated device: "
                f"{device_id}",
            )

    try:
        message = ValidMessage.model_validate(payload)
    except ValidationError as exc:
        return _reject_validation_error(exc)

    if message.measured_at - now > MAX_CLOCK_SKEW:
        return _reject(
            ReasonCode.FUTURE_TIMESTAMP,
            f"measured_at {message.measured_at.isoformat()} is more than "
            f"{MAX_CLOCK_SKEW} ahead",
        )

    return message


def message_key(msg: ValidMessage) -> tuple[str, UUID, int]:
    """Return the idempotency key: (device_id, boot_id, sequence_number)."""
    return (msg.device_id, msg.boot_id, msg.sequence_number)


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    # json.loads keeps the last duplicate, but other parsers may keep the first.
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate key: {key}")
        result[key] = value
    return result


def _reject_constant(token: str) -> NoReturn:
    # Python's json module accepts NaN and Infinity, which are not valid JSON.
    raise ValueError(f"{token} is not valid JSON")


def _reject_validation_error(exc: ValidationError) -> Rejection:
    errors = exc.errors(include_url=False, include_context=False, include_input=False)
    schema_errors = [
        error
        for error in errors
        if error["loc"][:1] != ("measurements",)
        or error["type"] not in _RANGE_ERROR_TYPES
    ]
    # Schema problems take precedence over range problems.
    reason = ReasonCode.SCHEMA_VIOLATION if schema_errors else ReasonCode.OUT_OF_RANGE
    error = (schema_errors or errors)[0]
    location = ".".join(str(part) for part in error["loc"]) or "payload"
    return _reject(reason, f"{location}: {error['msg']}")


def _reject(reason: ReasonCode, detail: str) -> Rejection:
    # Details can contain device-controlled text such as unknown field names.
    # Escape and truncate it so that it is always short and safe to log.
    escaped = detail.encode("unicode_escape").decode("ascii")
    return Rejection(reason, escaped[:_MAX_DETAIL_LENGTH])
