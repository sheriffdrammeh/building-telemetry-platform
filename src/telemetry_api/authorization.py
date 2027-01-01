"""Which devices a caller may read. The only place that decides it.

This deployment has one tenant: a caller with the permission to read may read every
device. If callers are ever limited to some buildings, only authorize() has to change,
because every query already takes its answer. ADR 005 describes what that would need.
"""

from dataclasses import dataclass

from telemetry_api.auth import Caller


class DeviceNotFound(Exception):
    """The device does not exist, or the caller may not know that it does."""


@dataclass(frozen=True, slots=True)
class Access:
    """What a query may return. Endpoints use this, and never an id from a request."""

    every_device: bool = False
    device_ids: tuple[str, ...] = ()

    def allows(self, device_id: str) -> bool:
        return self.every_device or device_id in self.device_ids

    @property
    def device_id(self) -> str:
        """The device of a request for one device."""
        [device_id] = self.device_ids
        return device_id


def authorize(caller: Caller, device_id: str | None = None) -> Access:
    """Return the access to one device, or to all that the caller may read.

    Raises DeviceNotFound for a device that the caller may not read.
    """
    if device_id is None:
        return Access(every_device=True)
    return Access(device_ids=(device_id,))
