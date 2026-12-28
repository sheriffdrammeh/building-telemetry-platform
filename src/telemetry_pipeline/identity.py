"""Which device sent an event. Security-critical.

An event carries two kinds of metadata, and only one of them can be trusted:

- System properties (AMQP message annotations). IoT Hub sets
  iothub-connection-device-id here from the connection the device authenticated
  with. The device cannot change it.
- Application properties (event.properties). A device sets these itself over
  MQTT. Trusting them would let any device impersonate another.

Cloud mode is verified against the source and decoder of azure-eventhub 5.15.1,
which exposes annotations in event.system_properties with both keys and values as
bytes. It must also be confirmed against a real IoT Hub in the Azure pass.
"""

from enum import StrEnum

from azure.eventhub import EventData

IDENTITY_KEY = "iothub-connection-device-id"


class IdentityMode(StrEnum):
    """Where the identity comes from. Always chosen explicitly, never detected."""

    CLOUD = "cloud"
    EMULATOR = "emulator"


class IdentityError(Exception):
    """The event has no usable authenticated identity."""


def authenticated_device_id(event: EventData, mode: IdentityMode) -> str:
    """Return the identity the device authenticated with, or raise IdentityError."""
    match mode:
        case IdentityMode.CLOUD:
            # Never fall back to event.properties here: see the module docstring.
            value = event.system_properties.get(IDENTITY_KEY.encode())
        case IdentityMode.EMULATOR:
            # The emulator cannot set system properties, so the sender, which
            # plays the role of IoT Hub, uses an application property instead.
            value = (event.properties or {}).get(IDENTITY_KEY.encode())
        case _:
            raise ValueError(f"unknown identity mode: {mode!r}")

    if not isinstance(value, bytes) or not value:
        raise IdentityError(f"{IDENTITY_KEY} is missing or not a string")
    if b"\x00" in value:
        # Never a real device id, and PostgreSQL cannot store it as text.
        raise IdentityError(f"{IDENTITY_KEY} contains a NUL character")
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise IdentityError(f"{IDENTITY_KEY} is not valid UTF-8") from exc
