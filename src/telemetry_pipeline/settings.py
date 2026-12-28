"""Names and connection strings for the streaming chain."""

import ipaddress
import re
from collections.abc import Mapping
from dataclasses import dataclass, field

from azure.eventhub import parse_connection_string

from telemetry_pipeline.identity import IdentityMode

EVENT_HUB = "telemetry"
CONSUMER_GROUP = "processing"
# One container per consumer group, so that alerting can get its own later.
CHECKPOINT_CONTAINER = f"checkpoints-{CONSUMER_GROUP}"

DEFAULT_EMULATOR_HOST = "localhost"
DEFAULT_AZURITE_HOST = "127.0.0.1"


# These are not secrets. Microsoft publishes them for its local emulators, and
# every installation has the same ones.
def _emulator_connection_string(host: str) -> str:
    return (
        f"Endpoint=sb://{host};"
        "SharedAccessKeyName=RootManageSharedAccessKey;"
        "SharedAccessKey=SAS_KEY_VALUE;"
        "UseDevelopmentEmulator=true;"
    )


def _azurite_connection_string(host: str) -> str:
    return (
        "DefaultEndpointsProtocol=http;"
        "AccountName=devstoreaccount1;"
        "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/"
        "K1SZFPTOtr/KBHBeksoGMGw==;"
        f"BlobEndpoint=http://{host}:10000/devstoreaccount1;"
    )


EMULATOR_CONNECTION_STRING = _emulator_connection_string(DEFAULT_EMULATOR_HOST)
AZURITE_CONNECTION_STRING = _azurite_connection_string(DEFAULT_AZURITE_HOST)

# Emulator mode trusts an identity that any device can set, so it must never reach
# a real Azure service. Only these hosts can be changed, never a whole connection
# string.
EMULATOR_HOST_VARIABLE = "TELEMETRY_EMULATOR_HOST"
AZURITE_HOST_VARIABLE = "TELEMETRY_AZURITE_HOST"

# One DNS label: without a dot it cannot name an Azure service. Lowercase, because
# the checkpoint path is lowercased by this SDK but not by KEDA. It starts with a
# letter, because some resolvers read a bare number as an IP address.
_HOST_LABEL = re.compile(r"[a-z]([a-z0-9-]{0,61}[a-z0-9])?")

# Cloud mode reads real secrets from these variables. They have no defaults and
# must never be committed.
EVENT_HUB_VARIABLE = "TELEMETRY_EVENTHUB_CONNECTION_STRING"
STORAGE_VARIABLE = "TELEMETRY_STORAGE_CONNECTION_STRING"


class SettingsError(ValueError):
    """The connection settings are missing or invalid."""


@dataclass(frozen=True)
class ConsumerSettings:
    # Kept out of repr(), so that a secret cannot end up in a log or traceback.
    event_hub_connection: str = field(repr=False)
    storage_connection: str = field(repr=False)
    namespace: str
    event_hub: str


def consumer_settings(
    mode: IdentityMode, environ: Mapping[str, str]
) -> ConsumerSettings:
    if mode is IdentityMode.EMULATOR:
        host = _local_host(environ, EMULATOR_HOST_VARIABLE, DEFAULT_EMULATOR_HOST)
        azurite = _local_host(environ, AZURITE_HOST_VARIABLE, DEFAULT_AZURITE_HOST)
        return ConsumerSettings(
            event_hub_connection=_emulator_connection_string(host),
            storage_connection=_azurite_connection_string(azurite),
            namespace=host,
            event_hub=EVENT_HUB,
        )

    missing = [
        name for name in (EVENT_HUB_VARIABLE, STORAGE_VARIABLE) if not environ.get(name)
    ]
    if missing:
        raise SettingsError(f"cloud mode requires {' and '.join(missing)}")

    connection = environ[EVENT_HUB_VARIABLE]
    try:
        parsed = parse_connection_string(connection)
    except ValueError:
        # The original error is dropped, because it could quote the secret.
        raise SettingsError(f"{EVENT_HUB_VARIABLE} is not valid") from None
    if not parsed.eventhub_name:
        # IoT Hub chooses this name, so there is nothing sensible to assume.
        raise SettingsError(f"{EVENT_HUB_VARIABLE} must contain EntityPath")
    return ConsumerSettings(
        event_hub_connection=connection,
        storage_connection=environ[STORAGE_VARIABLE],
        namespace=parsed.fully_qualified_namespace,
        event_hub=parsed.eventhub_name,
    )


def _local_host(environ: Mapping[str, str], variable: str, default: str) -> str:
    host = environ.get(variable, default)
    if not _HOST_LABEL.fullmatch(host):
        try:
            # Not ip_address(): it accepts any text as an IPv6 zone, such as
            # "fe80::1%;EntityPath=x", and KEDA cannot use an IPv6 host here.
            ipaddress.IPv4Address(host)
        except ValueError:
            raise SettingsError(
                f"{variable} must be an IPv4 address or a lowercase name without "
                f"dots, not {host!r}"
            ) from None
    return host
