"""Who is calling, proven by a signed token. Security-critical."""

from dataclasses import dataclass
from typing import Any

import jwt

from telemetry_api.jwks import KeyCache

# Never taken from the token. With HS256 in this list, the public key would be a password.
ALGORITHMS = ["RS256"]
LEEWAY_SECONDS = 60
# Entra puts the permissions of a user in scp, and those of an application in roles.
SCOPE = "Telemetry.Read"
ROLE = "Telemetry.Read.All"

_REASONS: list[tuple[type[Exception], str]] = [
    (jwt.ExpiredSignatureError, "token-expired"),
    (jwt.ImmatureSignatureError, "token-not-yet-valid"),
    (jwt.InvalidAudienceError, "wrong-audience"),
    (jwt.InvalidIssuerError, "wrong-issuer"),
    (jwt.InvalidAlgorithmError, "wrong-algorithm"),
    (jwt.InvalidSignatureError, "wrong-signature"),
    (jwt.MissingRequiredClaimError, "missing-claim"),
]


@dataclass(frozen=True, slots=True)
class Caller:
    # The subject of the token. Entra gives each application another one for the same
    # person, but it is still personal data.
    id: str


class TokenRefused(Exception):
    """The reason is for the log. The caller only learns that the token is not valid."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class PermissionMissing(Exception):
    """The token is valid, but does not allow reading."""

    def __init__(self, caller: Caller) -> None:
        super().__init__("permission missing")
        self.caller = caller


class Verifier:
    def __init__(self, keys: KeyCache, *, issuer: str, audience: str) -> None:
        self._keys = keys
        self._issuer = issuer
        self._audience = audience

    def verify(self, token: str) -> Caller:
        try:
            claims = self._claims(token)
        # RecursionError: the header is parsed before the signature is checked.
        except (jwt.InvalidTokenError, RecursionError) as exc:
            reason = next(
                (reason for type_, reason in _REASONS if isinstance(exc, type_)),
                "malformed-token",
            )
            raise TokenRefused(reason) from None
        caller = Caller(claims["sub"])
        if not _may_read(claims):
            raise PermissionMissing(caller)
        return caller

    def _claims(self, token: str) -> dict[str, Any]:
        header = jwt.get_unverified_header(token)
        if header.get("alg") not in ALGORITHMS:
            raise TokenRefused("wrong-algorithm")
        key_id = header.get("kid")
        # Only a name to look up. A key or a URL in the header is never used.
        key = self._keys.get(key_id) if isinstance(key_id, str) else None
        if key is None:
            raise TokenRefused("unknown-key")
        claims = jwt.decode(
            token,
            key,
            algorithms=ALGORITHMS,
            audience=self._audience,
            issuer=self._issuer,
            leeway=LEEWAY_SECONDS,
            options={
                "require": ["exp", "nbf", "iss", "aud", "sub"],
                "strict_aud": True,  # Exactly this audience, not a list that has it.
            },
        )
        if not claims["sub"]:
            raise TokenRefused("missing-claim")
        return claims


def _may_read(claims: dict[str, Any]) -> bool:
    scopes, roles = claims.get("scp"), claims.get("roles")
    return (isinstance(scopes, str) and SCOPE in scopes.split(" ")) or (
        isinstance(roles, list) and ROLE in roles
    )
