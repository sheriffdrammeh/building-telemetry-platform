"""What the API tests share: a token issuer, and a server to send requests to."""

import base64
import http.client
import json
import threading
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlencode

import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import FastAPI

from telemetry_api.__main__ import server

ISSUER = "https://issuer.test/tenant/v2.0"
AUDIENCE = "telemetry-api"


class Key:
    """A key pair that exists only in the memory of this test run."""

    def __init__(self, key_id: str = "key-1", bits: int = 2048) -> None:
        self.id = key_id
        self.private = rsa.generate_private_key(public_exponent=65537, key_size=bits)

    def jwk(self) -> dict[str, Any]:
        public = jwt.algorithms.RSAAlgorithm.to_jwk(
            self.private.public_key(), as_dict=True
        )
        return {**public, "kid": self.id, "use": "sig"}

    def token(self, *, headers: Mapping[str, Any] | None = None, **claims: Any) -> str:
        """A valid token, except for `claims`. A claim that is None is left out."""
        return jwt.encode(
            token_claims(**claims),
            self.private,
            algorithm="RS256",
            headers={"kid": self.id, **(headers or {})},
        )


def token_claims(**changes: Any) -> dict[str, Any]:
    now = int(time.time())
    claims = {
        "iss": ISSUER,
        "aud": AUDIENCE,
        "sub": "test-caller",
        "nbf": now,
        "exp": now + 600,
        "scp": "Telemetry.Read",
        **changes,
    }
    return {name: value for name, value in claims.items() if value is not None}


def unsigned(header: dict[str, Any], claims: dict[str, Any]) -> str:
    parts = (json.dumps(part).encode() for part in (header, claims))
    encoded = (base64.urlsafe_b64encode(part).decode().rstrip("=") for part in parts)
    return ".".join(encoded)


@dataclass(frozen=True)
class Answer:
    status: int
    headers: Mapping[str, str]
    text: str

    @property
    def body(self) -> Any:
        return json.loads(self.text)


class Client:
    def __init__(self, port: int, token: str | None = None) -> None:
        self.port = port
        self.token = token

    def get(
        self,
        path: str,
        *,
        token: str | None = None,
        method: str = "GET",
        timeout: float = 30,
        **parameters: Any,
    ) -> Answer:
        """`from_` stands for the parameter `from`, a reserved word in Python."""
        if "from_" in parameters:
            parameters["from"] = parameters.pop("from_")
        query = {name: value for name, value in parameters.items() if value is not None}
        target = f"{path}?{urlencode(query)}" if query else path
        token = token if token is not None else self.token
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        try:
            connection.request(method, target, headers=headers)
            response = connection.getresponse()
            text = response.read().decode()
            return Answer(
                response.status, {k.lower(): v for k, v in response.getheaders()}, text
            )
        finally:
            connection.close()

    def pages(self, path: str, **parameters: Any) -> Iterator[list[dict[str, Any]]]:
        cursor = None
        while True:
            answer = self.get(path, cursor=cursor, **parameters)
            assert answer.status == 200, answer.text
            yield answer.body["items"]
            previous, cursor = cursor, answer.body["next_cursor"]
            if cursor is None:
                return
            assert cursor != previous, "the cursor does not move"


@contextmanager
def serve(app: FastAPI) -> Iterator[Client]:
    """The real server on a free port, so that the tests see what a client sees."""
    running = server(app, "127.0.0.1", 0)
    thread = threading.Thread(target=running.run, daemon=True)
    thread.start()
    wait_until(lambda: running.started, 10)
    try:
        yield Client(running.servers[0].sockets[0].getsockname()[1])
    finally:
        running.should_exit = True
        thread.join(15)
        assert not thread.is_alive()


def wait_until(condition: Any, seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.05)


@contextmanager
def jwks_server(keys: list[Key]) -> Iterator[str]:
    """Serves the public keys. The list can be changed while it runs."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            body = json.dumps({"keys": [key.jwk() for key in keys]}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: Any) -> None:
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as httpd:
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        try:
            yield f"http://127.0.0.1:{httpd.server_port}/jwks.json"
        finally:
            httpd.shutdown()
