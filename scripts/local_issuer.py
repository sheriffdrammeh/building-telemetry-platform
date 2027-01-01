"""The token issuer of the local kind cluster. Local development only.

    uv run python scripts/local_issuer.py create   # A new private key
    uv run python scripts/local_issuer.py jwks     # Print its public part
    uv run python scripts/local_issuer.py token    # Print a token for one hour

`make deploy` runs the first two, so earlier tokens stop working. Only the local cluster
trusts this key. In Azure, Microsoft Entra ID issues the tokens.
"""

import argparse
import hashlib
import json
import os
import sys
import time
from pathlib import Path

import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

ROOT = Path(__file__).resolve().parent.parent
KEY_FILE = ROOT / ".secrets/issuer/private.pem"
# The same as in deploy/kind/values-api.yaml.
ISSUER = "http://test-issuer"
AUDIENCE = "telemetry-api"
LIFETIME_SECONDS = 3600


def create() -> None:
    if not (ROOT / "docker-compose.yml").is_file():
        sys.exit(f"{ROOT} is not the repository, so nothing was written")
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    KEY_FILE.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    KEY_FILE.parent.chmod(0o700)
    # A new file, so that it never has the mode of the old one or follows a link.
    KEY_FILE.unlink(missing_ok=True)
    with open(os.open(KEY_FILE, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as file:
        file.write(pem)


def _load() -> tuple[rsa.RSAPrivateKey, str]:
    """Return the key, and an id that changes with it."""
    try:
        pem = KEY_FILE.read_bytes()
    except FileNotFoundError:
        sys.exit("there is no local issuer yet: run `make deploy`")
    key = serialization.load_pem_private_key(pem, password=None)
    assert isinstance(key, rsa.RSAPrivateKey)
    modulus = str(key.public_key().public_numbers().n).encode()
    return key, hashlib.sha256(modulus).hexdigest()[:16]


def jwks() -> str:
    key, key_id = _load()
    public = jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key(), as_dict=True)
    return json.dumps({"keys": [{**public, "kid": key_id, "use": "sig"}]})


def token() -> str:
    key, key_id = _load()
    now = int(time.time())
    claims = {
        "iss": ISSUER,
        "aud": AUDIENCE,
        "sub": "local-developer",
        "nbf": now,
        "exp": now + LIFETIME_SECONDS,
        "scp": "Telemetry.Read",
    }
    return jwt.encode(claims, key, algorithm="RS256", headers={"kid": key_id})


def main() -> None:
    parser = argparse.ArgumentParser(description="The local token issuer.")
    parser.add_argument("action", choices=["create", "jwks", "token"])
    match parser.parse_args().action:
        case "create":
            create()
        case "jwks":
            print(jwks())
        case "token":
            print(token())


if __name__ == "__main__":
    main()
