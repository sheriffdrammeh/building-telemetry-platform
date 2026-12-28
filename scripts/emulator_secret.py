"""Print the Secret that KEDA uses in the local kind cluster.

    TELEMETRY_EMULATOR_HOST=... TELEMETRY_AZURITE_HOST=... \\
        uv run python scripts/emulator_secret.py | kubectl apply -f -

It holds only the emulators' public development keys. The strings come from the
consumer's own settings, so that both use the same namespace host and therefore the
same checkpoint path.
"""

import json
import os

from telemetry_pipeline.identity import IdentityMode
from telemetry_pipeline.settings import (
    EVENT_HUB_VARIABLE,
    STORAGE_VARIABLE,
    consumer_settings,
)


def main() -> None:
    settings = consumer_settings(IdentityMode.EMULATOR, os.environ)
    secret = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {"name": "telemetry-emulator"},
        "stringData": {
            EVENT_HUB_VARIABLE: f"{settings.event_hub_connection}"
            f"EntityPath={settings.event_hub}",
            STORAGE_VARIABLE: settings.storage_connection,
        },
    }
    print(json.dumps(secret))


if __name__ == "__main__":
    main()
