"""Tokens, their keys, and the settings of both. No database needed."""

import time

import jwt
import pytest
from api_access import AUDIENCE, ISSUER, Key, jwks_server, token_claims, unsigned, wait_until
from cryptography.hazmat.primitives import serialization

from telemetry_api import jwks
from telemetry_api.auth import Caller, PermissionMissing, TokenRefused, Verifier
from telemetry_api.jwks import KeyCache, KeysUnavailable, download, parse_keys
from telemetry_api.settings import TokenSettings, token_settings
from telemetry_pipeline.identity import IdentityMode
from telemetry_pipeline.settings import SettingsError

KEY = Key()
OTHER = Key("key-2")


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class Issuer:
    """Counts the downloads, and can be unavailable."""

    def __init__(self, *keys: Key) -> None:
        self.keys = list(keys)
        self.available = True
        self.downloads = 0

    def __call__(self):
        self.downloads += 1
        if not self.available:
            raise OSError("unavailable")
        return parse_keys({"keys": [key.jwk() for key in self.keys]})


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def issuer() -> Issuer:
    return Issuer(KEY)


@pytest.fixture
def keys(issuer, clock) -> KeyCache:
    """Without its thread: the tests call refresh_if_due() instead."""
    cache = KeyCache(issuer, clock=clock)
    cache.refresh()
    return cache


@pytest.fixture
def verifier(keys) -> Verifier:
    return Verifier(keys, issuer=ISSUER, audience=AUDIENCE)


def refresh_if_due(keys: KeyCache) -> None:
    """One turn of the background thread."""
    if keys.seconds_until_due() <= 0:
        keys.refresh()


# Tokens


@pytest.mark.parametrize(
    "claims",
    [
        {"scp": "Telemetry.Read"},
        {"scp": "openid Telemetry.Read"},
        {"scp": None, "roles": ["Telemetry.Read.All"]},
        # A difference between the clocks of up to a minute.
        {"exp": int(time.time()) - 30},
        {"nbf": int(time.time()) + 30},
    ],
)
def test_valid_token(verifier, claims):
    assert verifier.verify(KEY.token(**claims)) == Caller("test-caller")


def _hs256_with_the_public_key() -> str:
    """The classic attack: the public key, which everyone has, used as a password."""
    pem = KEY.private.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    signing_input = unsigned({"alg": "HS256", "kid": KEY.id}, token_claims())
    # By hand, because PyJWT refuses to sign with such a key.
    algorithm = jwt.algorithms.HMACAlgorithm(jwt.algorithms.HMACAlgorithm.SHA256)
    signature = jwt.utils.base64url_encode(algorithm.sign(signing_input.encode(), pem))
    return f"{signing_input}.{signature.decode()}"


def _changed_after_signing() -> str:
    header, _, signature = KEY.token().split(".")
    payload = unsigned({}, token_claims(sub="somebody-else")).split(".")[1]
    return f"{header}.{payload}.{signature}"


REFUSED = {
    "expired": (lambda: KEY.token(exp=int(time.time()) - 90), "token-expired"),
    "not yet valid": (lambda: KEY.token(nbf=int(time.time()) + 90), "token-not-yet-valid"),
    "wrong audience": (lambda: KEY.token(aud="other-api"), "wrong-audience"),
    "one of several audiences": (
        lambda: KEY.token(aud=[AUDIENCE, "other-api"]),
        "wrong-audience",
    ),
    "wrong issuer": (lambda: KEY.token(iss="https://evil.test"), "wrong-issuer"),
    "issuer with a suffix": (lambda: KEY.token(iss=ISSUER + "/"), "wrong-issuer"),
    "unknown key": (OTHER.token, "unknown-key"),
    "other key with a known id": (
        lambda: OTHER.token(headers={"kid": KEY.id}),
        "wrong-signature",
    ),
    "no key id": (
        lambda: unsigned({"alg": "RS256"}, token_claims()) + ".eA",
        "unknown-key",
    ),
    "key in the header": (
        lambda: OTHER.token(headers={"jwk": OTHER.jwk(), "jku": "http://evil.test"}),
        "unknown-key",
    ),
    "alg none": (
        lambda: unsigned({"alg": "none", "kid": KEY.id}, token_claims()) + ".",
        "wrong-algorithm",
    ),
    "HS256 with the public key": (_hs256_with_the_public_key, "wrong-algorithm"),
    "another RSA algorithm": (
        lambda: jwt.encode(
            token_claims(), KEY.private, algorithm="PS256", headers={"kid": KEY.id}
        ),
        "wrong-algorithm",
    ),
    "changed after signing": (_changed_after_signing, "wrong-signature"),
    "empty subject": (lambda: KEY.token(sub=""), "missing-claim"),
    **{
        f"without {name}": (lambda name=name: KEY.token(**{name: None}), "missing-claim")
        for name in ("exp", "nbf", "iss", "aud", "sub")
    },
    "not a token": (lambda: "not-a-token", "malformed-token"),
    "deeply nested header": (
        lambda: jwt.utils.base64url_encode(b"[" * 10_000).decode() + ".e30.",
        "malformed-token",
    ),
}


@pytest.mark.parametrize("name", REFUSED)
def test_token_is_refused(verifier, name):
    create, reason = REFUSED[name]
    with pytest.raises(TokenRefused) as error:
        verifier.verify(create())
    assert error.value.reason == reason


@pytest.mark.parametrize(
    "claims",
    [
        {"scp": None},
        {"scp": "Telemetry.ReadWrite"},
        {"scp": "telemetry.read"},
        {"scp": ["Telemetry.Read"]},
        {"scp": None, "roles": "Telemetry.Read.All"},
        {"scp": "Telemetry.Read.All"},  # The name of the role is not a scope,
        {"scp": None, "roles": ["Telemetry.Read"]},  # nor the other way around.
    ],
)
def test_token_without_permission(verifier, claims):
    with pytest.raises(PermissionMissing) as error:
        verifier.verify(KEY.token(**claims))
    assert error.value.caller == Caller("test-caller")


# Keys


def test_known_key_survives_jwks_outage(keys, issuer, clock, verifier):
    issuer.available = False
    clock.now += jwks.MAX_AGE_SECONDS - 1
    refresh_if_due(keys)
    assert issuer.downloads == 2
    verifier.verify(KEY.token())
    clock.now += 1
    with pytest.raises(KeysUnavailable):
        verifier.verify(KEY.token())
    issuer.available = True
    clock.now += jwks.RETRY_SECONDS
    refresh_if_due(keys)
    verifier.verify(KEY.token())


def test_unknown_key_is_refused_during_jwks_outage(keys, issuer, clock, verifier):
    issuer.available = False
    for _ in range(300):  # Five minutes, with several tokens per second.
        clock.now += 1
        for _ in range(5):
            with pytest.raises(TokenRefused, match="unknown-key"):
                verifier.verify(OTHER.token())
            refresh_if_due(keys)
    assert issuer.downloads == 1 + 300 / jwks.RETRY_SECONDS
    verifier.verify(KEY.token())


def test_rotated_key_is_accepted_after_refresh(keys, issuer, clock, verifier):
    clock.now += jwks.RETRY_SECONDS
    issuer.keys = [OTHER]
    refresh_if_due(keys)
    assert issuer.downloads == 1  # Nothing has asked for it yet.
    with pytest.raises(TokenRefused, match="unknown-key"):
        verifier.verify(OTHER.token())
    refresh_if_due(keys)
    verifier.verify(OTHER.token())
    with pytest.raises(TokenRefused, match="unknown-key"):
        verifier.verify(KEY.token())  # A removed key is gone.


def test_keys_are_refreshed_every_hour(keys, issuer, clock):
    clock.now += jwks.REFRESH_SECONDS - 1
    refresh_if_due(keys)
    assert issuer.downloads == 1
    clock.now += 1
    refresh_if_due(keys)
    assert issuer.downloads == 2


def test_an_empty_key_set_does_not_replace_the_keys(keys, issuer, clock, verifier):
    issuer.keys = []
    clock.now += jwks.REFRESH_SECONDS
    refresh_if_due(keys)
    assert issuer.downloads == 2
    verifier.verify(KEY.token())


def test_only_strong_public_signing_keys_are_used():
    symmetric = {"kty": "oct", "kid": "a", "k": "c2VjcmV0" * 8, "alg": "HS256"}
    encryption = {**OTHER.jwk(), "kid": "b", "use": "enc"}
    without_id = {k: v for k, v in OTHER.jwk().items() if k != "kid"}
    weak = Key("c", bits=1024).jwk()
    unusable = [symmetric, encryption, without_id, weak]
    assert list(parse_keys({"keys": [*unusable, KEY.jwk()]})) == [KEY.id]
    with pytest.raises((ValueError, jwt.PyJWTError)):
        parse_keys({"keys": unusable})


def test_the_background_thread_downloads_and_retries(monkeypatch):
    monkeypatch.setattr(jwks, "FIRST_RETRY_SECONDS", 0.05)
    served: list[Key] = []
    with jwks_server(served) as url:
        keys = KeyCache(lambda: download(url))
        keys.start()
        try:
            time.sleep(0.2)
            assert not keys.usable()
            served.append(KEY)
            wait_until(keys.usable, 5)
            assert keys.get(KEY.id) is not None
        finally:
            keys.stop()


# Settings


def settings(url: str, mode: IdentityMode = IdentityMode.EMULATOR) -> TokenSettings:
    environ = {
        "TELEMETRY_API_ISSUER": ISSUER,
        "TELEMETRY_API_AUDIENCE": AUDIENCE,
        "TELEMETRY_API_JWKS_URL": url,
    }
    return token_settings(mode, environ)


def test_settings():
    url = "http://test-issuer:8080/jwks.json"
    assert settings(url) == TokenSettings(ISSUER, AUDIENCE, url)
    url = "https://login.microsoftonline.com/tenant/discovery/v2.0/keys"
    assert settings(url, IdentityMode.CLOUD).jwks_url == url


@pytest.mark.parametrize(
    ("url", "mode"),
    [
        ("", "emulator"),
        ("http://keys.example.com/jwks.json", "emulator"),
        ("https://test-issuer/jwks.json", "emulator"),
        ("file:///etc/passwd", "emulator"),
        ("http://test-issuer/jwks.json", "cloud"),
        ("https:///jwks.json", "cloud"),
    ],
)
def test_unsafe_key_urls_are_refused(url, mode):
    with pytest.raises(SettingsError, match="TELEMETRY_API_JWKS_URL"):
        settings(url, IdentityMode(mode))
