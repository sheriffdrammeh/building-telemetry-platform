"""Whose tokens the API accepts."""

from collections.abc import Mapping
from dataclasses import dataclass
from urllib.parse import urlsplit

from telemetry_pipeline.identity import IdentityMode
from telemetry_pipeline.settings import SettingsError, check_local_host

ISSUER_VARIABLE = "TELEMETRY_API_ISSUER"
AUDIENCE_VARIABLE = "TELEMETRY_API_AUDIENCE"
JWKS_URL_VARIABLE = "TELEMETRY_API_JWKS_URL"


@dataclass(frozen=True)
class TokenSettings:
    issuer: str
    audience: str
    jwks_url: str


def token_settings(mode: IdentityMode, environ: Mapping[str, str]) -> TokenSettings:
    names = (ISSUER_VARIABLE, AUDIENCE_VARIABLE, JWKS_URL_VARIABLE)
    if missing := [name for name in names if not environ.get(name)]:
        raise SettingsError(f"set {' and '.join(missing)}")
    issuer, audience, jwks_url = (environ[name] for name in names)

    url = urlsplit(jwks_url)
    if mode is IdentityMode.EMULATOR:
        # Without TLS, whoever controls the network chooses the keys. So plain HTTP is only
        # for a host that cannot be outside this machine or cluster.
        if url.scheme != "http":
            raise SettingsError(f"{JWKS_URL_VARIABLE} must use http in emulator mode")
        check_local_host(url.hostname or "", JWKS_URL_VARIABLE)
    elif url.scheme != "https" or not url.hostname:
        raise SettingsError(f"{JWKS_URL_VARIABLE} must use https")
    return TokenSettings(issuer, audience, jwks_url)
