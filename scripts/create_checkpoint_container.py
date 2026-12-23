"""Create the checkpoint container in Azurite. Local development only.

In Azure, Terraform creates the container. The consumer never does: its managed
identity may read and write blobs, but not create containers.
"""

from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import ContainerClient

from telemetry_pipeline.settings import (
    AZURITE_CONNECTION_STRING,
    CHECKPOINT_CONTAINER,
)


def main() -> None:
    with ContainerClient.from_connection_string(
        AZURITE_CONNECTION_STRING, CHECKPOINT_CONTAINER
    ) as container:
        try:
            container.create_container()
        except ResourceExistsError:
            print(f"Container {CHECKPOINT_CONTAINER} already exists")
        else:
            print(f"Created container {CHECKPOINT_CONTAINER}")


if __name__ == "__main__":
    main()
