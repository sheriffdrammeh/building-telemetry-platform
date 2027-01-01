"""Names and connection strings for the streaming chain."""

import ipaddress
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path

from azure.eventhub import parse_connection_string

from telemetry_pipeline.identity import IdentityMode

EVENT_HUB = "telemetry"
CONSUMER_GROUP = "processing"
ALERTING_CONSUMER_GROUP = "alerting"


def checkpoint_container(consumer_group: str) -> str:
    """One container per consumer group. The Helm chart builds the same name."""
    return f"checkpoints-{consumer_group}"


CHECKPOINT_CONTAINER = checkpoint_container(CONSUMER_GROUP)

DEFAULT_EMULATOR_HOST = "localhost"
DEFAULT_AZURITE_HOST = "127.0.0.1"
DEFAULT_POSTGRES_HOST = "127.0.0.1"

POSTGRES_DATABASE = "telemetry"
# The same port in the container and on the host. Not 5432, which another local
# PostgreSQL often uses already.
POSTGRES_PORT = 15432
# `make up` creates one password file per role here, named after the role.
POSTGRES_PASSWORD_DIRECTORY = Path(".secrets/postgres")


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
POSTGRES_HOST_VARIABLE = "TELEMETRY_POSTGRES_HOST"
# The path of a file, never the password itself: environment variables are easily
# printed, and child processes inherit them.
POSTGRES_PASSWORD_FILE_VARIABLE = "TELEMETRY_POSTGRES_PASSWORD_FILE"

# libpq reads these by itself, and they would override the host checked here.
_LIBPQ_HOST_VARIABLES = ("PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE")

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
    consumer_group: str = CONSUMER_GROUP


class DatabaseRole(StrEnum):
    """PostgreSQL roles. Each program connects as exactly one of them."""

    MIGRATOR = "telemetry_migrator"
    CONSUMER = "telemetry_consumer"
    REPLAY = "telemetry_replay"
    ALERTING = "telemetry_alerting"
    API = "telemetry_api"


@dataclass(frozen=True)
class DatabaseSettings:
    host: str
    user: str
    password_file: Path


def database_settings(
    mode: IdentityMode, role: DatabaseRole, environ: Mapping[str, str]
) -> DatabaseSettings:
    if mode is not IdentityMode.EMULATOR:
        raise SettingsError(
            f"{mode} mode is not supported yet: the Azure pass adds the connection to "
            "Azure Database for PostgreSQL. Use --mode emulator."
        )
    for variable in _LIBPQ_HOST_VARIABLES:
        if variable in environ:
            raise SettingsError(
                f"unset {variable}: it could send emulator mode to another server"
            )
    file = environ.get(POSTGRES_PASSWORD_FILE_VARIABLE)
    return DatabaseSettings(
        host=_local_host(environ, POSTGRES_HOST_VARIABLE, DEFAULT_POSTGRES_HOST),
        user=role.value,
        password_file=Path(file) if file else POSTGRES_PASSWORD_DIRECTORY / role.value,
    )


def consumer_settings(
    mode: IdentityMode,
    environ: Mapping[str, str],
    consumer_group: str = CONSUMER_GROUP,
) -> ConsumerSettings:
    if mode is IdentityMode.EMULATOR:
        host = _local_host(environ, EMULATOR_HOST_VARIABLE, DEFAULT_EMULATOR_HOST)
        azurite = _local_host(environ, AZURITE_HOST_VARIABLE, DEFAULT_AZURITE_HOST)
        return ConsumerSettings(
            event_hub_connection=_emulator_connection_string(host),
            storage_connection=_azurite_connection_string(azurite),
            namespace=host,
            event_hub=EVENT_HUB,
            consumer_group=consumer_group,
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
        consumer_group=consumer_group,
    )


def _local_host(environ: Mapping[str, str], variable: str, default: str) -> str:
    return check_local_host(environ.get(variable, default), variable)


def check_local_host(host: str, variable: str) -> str:
    """Return the host, or raise if it could name an Azure service."""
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
