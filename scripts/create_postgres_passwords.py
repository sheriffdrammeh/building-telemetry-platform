"""Create the random passwords of the local PostgreSQL. Local development only.

Existing files are kept. The passwords are never printed. In Azure there are none:
Microsoft Entra authentication replaces them.
"""

import os
import secrets
import sys
from pathlib import Path

from telemetry_pipeline.settings import POSTGRES_PASSWORD_DIRECTORY, DatabaseRole

ROOT = Path(__file__).resolve().parent.parent
SUPERUSER = "postgres"


def create_passwords(directory: Path) -> list[str]:
    """Create the missing files and return their names."""
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    directory.chmod(0o700)
    created = []
    for name in (SUPERUSER, *DatabaseRole):
        path = directory / name
        try:
            # O_EXCL also refuses to write through a symbolic link.
            file = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            path.chmod(0o600)
            continue
        with open(file, "w", encoding="utf-8") as stream:
            stream.write(secrets.token_urlsafe(32))
        created.append(str(name))
    return created


def main() -> None:
    if not (ROOT / "docker-compose.yml").is_file():
        sys.exit(f"{ROOT} is not the repository, so nothing was written")
    created = create_passwords(ROOT / POSTGRES_PASSWORD_DIRECTORY)
    print(f"Created {len(created)} password files in {POSTGRES_PASSWORD_DIRECTORY}")


if __name__ == "__main__":
    main()
