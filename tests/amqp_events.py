"""Build received events from AMQP bytes, using the SDK's own decoder.

An EventData created with the constructor does not look like a received one: its
property names stay str, while the SDK decodes received names and values to bytes.
IoT Hub's identity is an AMQP message annotation, which is encoded here as it is
on the wire: a symbol as the key and a string as the value.
"""

import struct
from datetime import datetime

from azure.eventhub import EventData

IDENTITY_KEY = "iothub-connection-device-id"

_ANNOTATIONS = 0x72
_APPLICATION_PROPERTIES = 0x74
_DATA = 0x75


def _symbol(value: str) -> bytes:
    return b"\xb3" + struct.pack(">I", len(value.encode())) + value.encode()


def _string(value: str) -> bytes:
    return b"\xb1" + struct.pack(">I", len(value.encode())) + value.encode()


def _binary(value: bytes) -> bytes:
    return b"\xb0" + struct.pack(">I", len(value)) + value


def _long(value: int) -> bytes:
    return b"\x81" + struct.pack(">q", value)


def _timestamp(value: datetime) -> bytes:
    return b"\x83" + struct.pack(">q", round(value.timestamp() * 1000))


def _map(*items: bytes) -> bytes:
    content = struct.pack(">I", len(items)) + b"".join(items)
    return b"\xd1" + struct.pack(">I", len(content)) + content


def _section(code: int, value: bytes) -> bytes:
    return b"\x00\x53" + bytes([code]) + value


def received_event(
    body: bytes = b"{}",
    *,
    trusted_id: str | None = None,
    application_id: str | None = None,
    enqueued_time: datetime | None = None,
    offset: int = 0,
) -> EventData:
    """trusted_id is set by IoT Hub. application_id is what a device can set."""
    annotations = [
        _symbol("x-opt-sequence-number"),
        _long(offset),
        _symbol("x-opt-offset"),
        _string(str(offset)),
    ]
    if enqueued_time is not None:
        annotations += [_symbol("x-opt-enqueued-time"), _timestamp(enqueued_time)]
    if trusted_id is not None:
        annotations += [_symbol(IDENTITY_KEY), _string(trusted_id)]

    message = _section(_ANNOTATIONS, _map(*annotations))
    if application_id is not None:
        properties = _map(_string(IDENTITY_KEY), _string(application_id))
        message += _section(_APPLICATION_PROPERTIES, properties)
    return EventData.from_bytes(message + _section(_DATA, _binary(body)))
