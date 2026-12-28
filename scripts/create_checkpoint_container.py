"""Create the checkpoint containers in Azurite. Local development only.

In Azure, Terraform creates them. The consumers never do: their managed
identities may read and write blobs, but not create containers.
"""

from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import ContainerClient

from telemetry_pipeline.settings import (
    ALERTING_CONSUMER_GROUP,
    AZURITE_CONNECTION_STRING,
    CONSUMER_GROUP,
    checkpoint_container,
)


def main() -> None:
    for group in (CONSUMER_GROUP, ALERTING_CONSUMER_GROUP):
        name = checkpoint_container(group)
        with ContainerClient.from_connection_string(
            AZURITE_CONNECTION_STRING, name
        ) as container:
            try:
                container.create_container()
            except ResourceExistsError:
                print(f"Container {name} already exists")
            else:
                print(f"Created container {name}")


if __name__ == "__main__":
    main()
