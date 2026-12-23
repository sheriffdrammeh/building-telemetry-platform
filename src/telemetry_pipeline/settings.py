"""Names and connection strings for the streaming chain."""

from collections.abc import Mapping
from dataclasses import dataclass, field

from azure.eventhub import parse_connection_string

from telemetry_pipeline.identity import IdentityMode

EVENT_HUB = "telemetry"
CONSUMER_GROUP = "processing"
# One container per consumer group, so that alerting can get its own later.
CHECKPOINT_CONTAINER = f"checkpoints-{CONSUMER_GROUP}"

# These are not secrets. Microsoft publishes them for its local emulators, every
# installation has the same ones, and they only work against localhost.
EMULATOR_CONNECTION_STRING = (
    "Endpoint=sb://localhost;"
    "SharedAccessKeyName=RootManageSharedAccessKey;"
    "SharedAccessKey=SAS_KEY_VALUE;"
    "UseDevelopmentEmulator=true;"
)
AZURITE_CONNECTION_STRING = (
    "DefaultEndpointsProtocol=http;"
    "AccountName=devstoreaccount1;"
    "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/"
    "K1SZFPTOtr/KBHBeksoGMGw==;"
    "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;"
)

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
        return ConsumerSettings(
            event_hub_connection=EMULATOR_CONNECTION_STRING,
            storage_connection=AZURITE_CONNECTION_STRING,
            namespace="localhost",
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
