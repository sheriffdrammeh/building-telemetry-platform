"""The public keys of the token issuer, refreshed in the background.

A request never waits for the issuer, so a slow or failing one cannot hold up the API.
PyJWT has a client with a cache too, but it rejects its keys as soon as they expire, also
while the issuer is unavailable, and holds a lock during each download.
"""

import logging
import threading
import time
from collections.abc import Callable, Mapping
from typing import Any

import jwt
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey

REFRESH_SECONDS = 3600.0
# How long the keys stay usable after the last successful download.
MAX_AGE_SECONDS = 24 * 3600.0
# At most one attempt per minute, also when many tokens have an unknown key.
RETRY_SECONDS = 60.0
# Without any keys nobody can use the API, so do not wait that long.
FIRST_RETRY_SECONDS = 5.0
_DOWNLOAD_TIMEOUT_SECONDS = 5.0
_MIN_KEY_BITS = 2048

type Keys = Mapping[str, RSAPublicKey]

_log = logging.getLogger(__name__)


class KeysUnavailable(Exception):
    """There are no keys, or they are too old. Trying again later may work."""


def parse_keys(jwks: dict[str, Any]) -> Keys:
    """Return the usable keys by id, or raise if there are none."""
    keys = {
        key.key_id: key.key
        for key in jwt.PyJWKSet.from_dict(jwks).keys
        if key.key_id
        and key.public_key_use in ("sig", None)
        # Never a symmetric key: anyone who can read it could sign tokens with it.
        and isinstance(key.key, RSAPublicKey)
        and key.key.key_size >= _MIN_KEY_BITS
    }
    if not keys:
        raise ValueError("the key set has no usable keys")
    return keys


def download(url: str) -> Keys:
    # Only its download is used here: it does not follow redirects.
    client = jwt.PyJWKClient(
        url, cache_jwk_set=False, timeout=_DOWNLOAD_TIMEOUT_SECONDS
    )
    return parse_keys(client.fetch_data())


class KeyCache:
    def __init__(
        self,
        fetch: Callable[[], Keys],
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._fetch = fetch
        self._clock = clock
        self._keys: Keys = {}
        self._fetched_at = -float("inf")
        self._attempted_at = -float("inf")
        self._wanted = False
        self._stopped = False
        self._changed = threading.Condition()
        self._thread = threading.Thread(target=self._run, name="jwks", daemon=True)

    def usable(self) -> bool:
        return self._clock() - self._fetched_at < MAX_AGE_SECONDS

    def get(self, key_id: str) -> RSAPublicKey | None:
        """Return the key, or None if it is unknown. That also asks for a refresh."""
        if not self.usable():
            raise KeysUnavailable("there are no current keys")
        key = self._keys.get(key_id)
        if key is None:
            with self._changed:
                self._wanted = True
                self._changed.notify()
        return key

    def refresh(self) -> None:
        """Replace all keys, so that a removed one is no longer accepted.

        After a failure the old keys stay, until they are too old.
        """
        self._attempted_at = self._clock()
        self._wanted = False
        try:
            self._keys = self._fetch()
        except Exception as exc:  # Whatever it is, this thread must go on.
            _log.warning("cannot refresh the token keys: %s", type(exc).__name__)
        else:
            self._fetched_at = self._clock()

    def seconds_until_due(self) -> float:
        if not self._keys:
            wait = FIRST_RETRY_SECONDS
        elif self._wanted or self._fetched_at < self._attempted_at:
            wait = RETRY_SECONDS
        else:
            wait = REFRESH_SECONDS
        return self._attempted_at + wait - self._clock()

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        with self._changed:
            self._stopped = True
            self._changed.notify()

    def _run(self) -> None:
        while True:
            with self._changed:
                while not self._stopped and (wait := self.seconds_until_due()) > 0:
                    self._changed.wait(wait)
                if self._stopped:
                    return
            self.refresh()
