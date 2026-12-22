import json
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import pytest

from telemetry_core.models import MAX_SEQUENCE_NUMBER, ValidMessage
from telemetry_core.validation import (
    MAX_PAYLOAD_BYTES,
    ReasonCode,
    Rejection,
    message_key,
    validate,
)

NOW = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
DEVICE_ID = "sensor-001"
BOOT_ID = "6f1c2b1e-8a57-4f0e-9d55-0c1f5b7f3a10"
OTHER_BOOT_ID = "b0a7c1de-3f42-4c8b-a1d6-52e9f8047c33"


def payload(**overrides: Any) -> dict[str, Any]:
    message = {
        "schema_version": 1,
        "device_id": DEVICE_ID,
        "boot_id": BOOT_ID,
        "sequence_number": 1024,
        "measured_at": "2026-12-22T10:00:00Z",
        "measurements": {"temperature": 23.5, "humidity": 45.0, "co2": 850},
    }
    return message | overrides


def with_measurement(name: str, value: Any) -> dict[str, Any]:
    message = payload()
    message["measurements"][name] = value
    return message


def run(message: Any) -> ValidMessage | Rejection:
    return validate(json.dumps(message).encode(), DEVICE_ID, NOW)


def assert_valid(result: ValidMessage | Rejection) -> ValidMessage:
    assert isinstance(result, ValidMessage), result
    return result


def assert_rejected(result: ValidMessage | Rejection, reason: ReasonCode) -> None:
    assert isinstance(result, Rejection), result
    assert result.reason is reason
    assert 0 < len(result.detail) <= 200


def test_valid_message_is_normalized_to_utc():
    message = assert_valid(run(payload(measured_at="2026-12-22T11:00:00+01:00")))

    assert message.measured_at == NOW
    assert message.measured_at.tzinfo is UTC
    assert message.device_id == DEVICE_ID
    assert message.boot_id == UUID(BOOT_ID)
    assert message.sequence_number == 1024
    assert message.measurements.temperature == 23.5
    assert message.measurements.humidity == 45.0
    assert message.measurements.co2 == 850


def test_integer_measurements_are_valid():
    measurements = {"temperature": 23, "humidity": 45, "co2": 850}
    message = assert_valid(run(payload(measurements=measurements)))
    assert message.measurements.model_dump() == measurements


# Size


def test_payload_size_limit():
    raw = json.dumps(payload()).encode()

    assert_valid(validate(raw.ljust(MAX_PAYLOAD_BYTES), DEVICE_ID, NOW))
    assert_rejected(
        validate(raw.ljust(MAX_PAYLOAD_BYTES + 1), DEVICE_ID, NOW),
        ReasonCode.PAYLOAD_TOO_LARGE,
    )


# JSON


@pytest.mark.parametrize(
    "raw",
    [b"", b"{", b"\xff\xfe", b"[" * MAX_PAYLOAD_BYTES],
    ids=["empty", "truncated", "not-utf8", "deeply-nested"],
)
def test_invalid_json(raw: bytes):
    assert_rejected(validate(raw, DEVICE_ID, NOW), ReasonCode.INVALID_JSON)


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_non_finite_constants_are_invalid_json(value: float):
    # json.dumps writes these as NaN, Infinity and -Infinity.
    assert_rejected(run(with_measurement("temperature", value)), ReasonCode.INVALID_JSON)


def test_duplicate_top_level_key_is_invalid_json():
    # The last value matches the authenticated device, so only the duplicate
    # check can catch this payload.
    raw = json.dumps(payload()).replace("{", '{"device_id": "sensor-002", ', 1)
    assert_rejected(validate(raw.encode(), DEVICE_ID, NOW), ReasonCode.INVALID_JSON)


def test_duplicate_nested_key_is_invalid_json():
    raw = json.dumps(payload()).replace('"co2": 850', '"co2": 850, "co2": 850')
    assert_rejected(validate(raw.encode(), DEVICE_ID, NOW), ReasonCode.INVALID_JSON)


# Schema version


@pytest.mark.parametrize("version", [0, 2])
def test_unsupported_schema_version(version: int):
    assert_rejected(
        run(payload(schema_version=version)), ReasonCode.UNSUPPORTED_SCHEMA_VERSION
    )


@pytest.mark.parametrize("version", [True, 1.0, "1", None])
def test_non_integer_schema_version(version: Any):
    assert_rejected(run(payload(schema_version=version)), ReasonCode.SCHEMA_VIOLATION)


# Schema


@pytest.mark.parametrize("message", [[], "text", 1, None])
def test_payload_must_be_an_object(message: Any):
    assert_rejected(run(message), ReasonCode.SCHEMA_VIOLATION)


@pytest.mark.parametrize("field", list(payload()))
def test_missing_field(field: str):
    message = payload()
    del message[field]
    assert_rejected(run(message), ReasonCode.SCHEMA_VIOLATION)


@pytest.mark.parametrize("name", ["temperature", "humidity", "co2"])
def test_missing_measurement(name: str):
    message = payload()
    del message["measurements"][name]
    assert_rejected(run(message), ReasonCode.SCHEMA_VIOLATION)


@pytest.mark.parametrize(
    "overrides",
    [
        {"device_id": 5},
        {"boot_id": "not-a-uuid"},
        {"boot_id": 5},
        {"sequence_number": 0},
        {"sequence_number": 2**63},
        {"sequence_number": True},
        {"sequence_number": 1.0},
        {"sequence_number": "1"},
        {"firmware": "1.2.3"},
        {"enqueued_at": "2026-12-22T10:00:00Z"},
        {"processed_at": "2026-12-22T10:00:00Z"},
    ],
    ids=str,
)
def test_schema_violation(overrides: dict[str, Any]):
    assert_rejected(run(payload(**overrides)), ReasonCode.SCHEMA_VIOLATION)


@pytest.mark.parametrize("device_id", ["ab", "a" * 65, "Sensor-001", "sensor-001\n"])
def test_malformed_device_id(device_id: str):
    # Authenticate with the same id, so that the identity check passes.
    raw = json.dumps(payload(device_id=device_id)).encode()
    assert_rejected(validate(raw, device_id, NOW), ReasonCode.SCHEMA_VIOLATION)


def test_largest_sequence_number_passes():
    assert MAX_SEQUENCE_NUMBER == 2**63 - 1
    message = assert_valid(run(payload(sequence_number=2**63 - 1)))
    assert message.sequence_number == 2**63 - 1


@pytest.mark.parametrize("value", ["23.5", True, None])
def test_measurement_is_not_coerced(value: Any):
    assert_rejected(
        run(with_measurement("temperature", value)), ReasonCode.SCHEMA_VIOLATION
    )


def test_unknown_measurement():
    assert_rejected(run(with_measurement("pressure", 1013)), ReasonCode.SCHEMA_VIOLATION)


def test_detail_escapes_and_truncates_device_controlled_text():
    result = run(payload(**{"x\nforged log line" + "x" * 500: 1}))

    assert_rejected(result, ReasonCode.SCHEMA_VIOLATION)
    assert "\n" not in result.detail


# Ranges


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("temperature", -40),
        ("temperature", 85),
        ("humidity", 0),
        ("humidity", 100),
        ("co2", 0),
        ("co2", 40_000),
    ],
)
def test_range_boundaries_pass(name: str, value: float):
    assert_valid(run(with_measurement(name, value)))


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("temperature", -40.01),
        ("temperature", 85.01),
        ("humidity", -0.01),
        ("humidity", 100.01),
        ("co2", -0.01),
        ("co2", 40_000.01),
    ],
)
def test_just_outside_range(name: str, value: float):
    assert_rejected(run(with_measurement(name, value)), ReasonCode.OUT_OF_RANGE)


def test_number_overflowing_to_infinity_is_out_of_range():
    # 1e999 is valid JSON, but Python parses it as infinity.
    raw = json.dumps(payload()).replace("23.5", "1e999").encode()
    assert_rejected(validate(raw, DEVICE_ID, NOW), ReasonCode.OUT_OF_RANGE)


# Timestamp


@pytest.mark.parametrize(
    "value",
    [
        "2026-12-22T10:00:00",
        "2026-12-22",
        "2026-13-01T10:00:00Z",
        "1798020000",
        1798020000,
        "0001-01-01T00:00:00+05:00",
    ],
    ids=["naive", "date-only", "month-13", "epoch-string", "epoch-int", "utc-overflow"],
)
def test_invalid_timestamp(value: Any):
    assert_rejected(run(payload(measured_at=value)), ReasonCode.SCHEMA_VIOLATION)


def test_negative_utc_offset_is_normalized_to_utc():
    message = assert_valid(run(payload(measured_at="2026-12-22T05:00:00-05:00")))
    assert message.measured_at == NOW
    assert message.measured_at.tzinfo is UTC


def test_timestamp_exactly_five_minutes_ahead_passes():
    ahead = NOW + timedelta(minutes=5)
    assert_valid(run(payload(measured_at=ahead.isoformat())))


def test_timestamp_just_over_five_minutes_ahead():
    ahead = NOW + timedelta(minutes=5, microseconds=1)
    assert_rejected(
        run(payload(measured_at=ahead.isoformat())), ReasonCode.FUTURE_TIMESTAMP
    )


def test_very_old_timestamp_passes():
    assert_valid(run(payload(measured_at="2001-01-01T00:00:00Z")))


# Identity


def test_identity_mismatch():
    raw = json.dumps(payload()).encode()
    assert_rejected(validate(raw, "sensor-002", NOW), ReasonCode.IDENTITY_MISMATCH)


@pytest.mark.parametrize(
    "overrides",
    [
        {"device_id": "sensor-002", "measured_at": "2030-01-01T00:00:00Z"},
        {"device_id": "sensor-002", "boot_id": "not-a-uuid"},
        {"device_id": "SENSOR-002"},
    ],
    ids=["future-timestamp", "invalid-boot-id", "malformed-device-id"],
)
def test_identity_mismatch_is_not_hidden_by_bad_data(overrides: dict[str, Any]):
    assert_rejected(run(payload(**overrides)), ReasonCode.IDENTITY_MISMATCH)


def test_earlier_checks_take_precedence_over_identity_mismatch():
    raw = json.dumps(payload(device_id="sensor-002")).encode()
    unsupported = payload(device_id="sensor-002", schema_version=2)

    assert_rejected(
        validate(raw.ljust(MAX_PAYLOAD_BYTES + 1), DEVICE_ID, NOW),
        ReasonCode.PAYLOAD_TOO_LARGE,
    )
    assert_rejected(validate(raw[:-1], DEVICE_ID, NOW), ReasonCode.INVALID_JSON)
    assert_rejected(run(unsupported), ReasonCode.UNSUPPORTED_SCHEMA_VERSION)


# Check order


def test_first_failing_check_determines_the_reason():
    """Start with every check failing, then fix them one at a time."""
    message = payload(
        schema_version=2,
        device_id="sensor-002",
        sequence_number=0,
        measured_at="2030-01-01T00:00:00Z",
        measurements={"temperature": 999, "humidity": 45.0, "co2": 850},
    )

    def reason(raw: bytes) -> ReasonCode:
        result = validate(raw, DEVICE_ID, NOW)
        assert isinstance(result, Rejection), result
        return result.reason

    def encoded() -> bytes:
        return json.dumps(message).encode()

    truncated = encoded()[:-1]
    assert reason(truncated.ljust(MAX_PAYLOAD_BYTES + 1)) is ReasonCode.PAYLOAD_TOO_LARGE
    assert reason(truncated) is ReasonCode.INVALID_JSON
    assert reason(encoded()) is ReasonCode.UNSUPPORTED_SCHEMA_VERSION
    message["schema_version"] = 1
    assert reason(encoded()) is ReasonCode.IDENTITY_MISMATCH
    message["device_id"] = DEVICE_ID
    assert reason(encoded()) is ReasonCode.SCHEMA_VIOLATION
    message["sequence_number"] = 1
    assert reason(encoded()) is ReasonCode.OUT_OF_RANGE
    message["measurements"]["temperature"] = 23.5
    assert reason(encoded()) is ReasonCode.FUTURE_TIMESTAMP
    message["measured_at"] = "2026-12-22T10:00:00Z"
    assert_valid(validate(encoded(), DEVICE_ID, NOW))


# Idempotency key


def test_message_key():
    message = assert_valid(run(payload()))
    assert message_key(message) == (DEVICE_ID, UUID(BOOT_ID), 1024)


def test_message_key_is_stable_for_a_redelivery():
    first = assert_valid(run(payload()))
    second = assert_valid(run(payload()))
    assert message_key(first) == message_key(second)


def test_message_key_differs_after_reboot():
    before = assert_valid(run(payload(boot_id=BOOT_ID)))
    after = assert_valid(run(payload(boot_id=OTHER_BOOT_ID)))

    assert before.sequence_number == after.sequence_number
    assert message_key(before) != message_key(after)
