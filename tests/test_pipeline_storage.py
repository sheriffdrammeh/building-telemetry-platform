"""The parts of storage that need no database. See also test_storage_integration.py."""

import hashlib
import json
from datetime import UTC, datetime

import pytest

from telemetry_core.models import ValidMessage
from telemetry_core.validation import validate
from telemetry_pipeline.storage import (
    PAYLOAD_PREFIX_BYTES,
    Received,
    Refusal,
    Source,
    Store,
    _dead_letter_row,
    _values,
)

NOW = datetime(2026, 12, 28, 10, 0, tzinfo=UTC)
SOURCE = Source("localhost", "telemetry", "0", "7", 7, NOW)


def message(measured_at: str, temperature: str) -> ValidMessage:
    text = json.dumps(
        {
            "schema_version": 1,
            "device_id": "sensor-0001",
            "boot_id": "6f1c2b1e-8a57-4f0e-9d55-0c1f5b7f3a10",
            "sequence_number": 1,
            "measured_at": measured_at,
            "measurements": {"temperature": 0, "humidity": 45, "co2": 600},
        }
    ).replace('"temperature": 0', f'"temperature": {temperature}')
    result = validate(text.encode(), "sensor-0001", NOW)
    assert isinstance(result, ValidMessage), result
    return result


@pytest.mark.parametrize(
    ("measured_at", "temperature"),
    [
        ("2026-12-28T11:00:00+02:00", "21"),
        ("2026-12-28T09:00:00.000Z", "2.1e1"),
        ("2026-12-28T09:00:00Z", "21.000"),
    ],
)
def test_same_values_in_another_format_are_equal(measured_at, temperature):
    original = message("2026-12-28T09:00:00Z", "21.0")
    assert _values(message(measured_at, temperature)) == _values(original)


def test_other_values_are_not_equal():
    original = _values(message("2026-12-28T09:00:00Z", "21.0"))
    assert _values(message("2026-12-28T09:00:01Z", "21.0")) != original
    assert _values(message("2026-12-28T09:00:00Z", "21.1")) != original


def dead_letter(payload: bytes) -> tuple:
    received = Received(SOURCE, payload, "sensor-0001", Refusal("code", "why"))
    return _dead_letter_row(received, received.verdict)


def test_too_large_payload_keeps_only_size_hash_and_prefix():
    payload = bytes(range(256)) * 20
    assert dead_letter(payload)[:6] == (
        "code",
        "why",
        None,
        5120,
        hashlib.sha256(payload).digest(),
        payload[:PAYLOAD_PREFIX_BYTES],
    )


def test_payload_at_the_limit_is_stored_in_full():
    payload = b"x" * 4096
    _, _, stored, size, _, prefix = dead_letter(payload)[:6]
    assert (stored, size, prefix) == (payload, 4096, None)


def test_a_failed_attempt_closes_the_connection_and_the_next_one_reconnects():
    class Broken:
        closed = False

        def execute(self, *args: object) -> None:
            raise RuntimeError("broken")

        def close(self) -> None:
            self.closed = True

    connections: list[Broken] = []

    def connect() -> Broken:
        connections.append(Broken())
        return connections[-1]

    store = Store(connect)
    for _ in range(2):
        with pytest.raises(RuntimeError):
            store.write([])
    assert [connection.closed for connection in connections] == [True, True]
