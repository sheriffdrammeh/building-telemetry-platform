"""The lists that cover every device, kept in memory and refreshed in the background.

These are the latest values and the open alerts. Reading them after a restart of the
database, when nothing is in any cache, takes many seconds, so no request waits for it.
Each answer says how old it is, and data that is too old is not served at all.
"""

import logging
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

# From the end of one refresh to the start of the next. Devices send every 10 seconds.
REFRESH_SECONDS = 10.0
# Without any lists the pod is not ready, so do not wait that long.
FIRST_RETRY_SECONDS = 2.0
# After that, no answer is better than one that hides new alerts. See ADR 005.
MAX_AGE_SECONDS = 300.0

_log = logging.getLogger(__name__)


class ListsUnavailable(Exception):
    """There are no lists yet, or they are too old. Trying again later may work."""


@dataclass(frozen=True, slots=True)
class Snapshot:
    """Contains whatever was stored before `as_of`."""

    as_of: datetime
    devices: Sequence[Mapping[str, Any]]  # By id.
    open_alerts: Sequence[Mapping[str, Any]]  # Newest first.


class CachedLists:
    def __init__(
        self,
        fetch: Callable[[], Snapshot],
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._fetch = fetch
        # Measures the age without the time of day, which can be wrong on this machine.
        self._clock = clock
        # One value, so that a request never sees a new list with an old age.
        self._current: tuple[float, Snapshot] | None = None
        self._failing = False
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="lists", daemon=True)

    def loaded(self) -> bool:
        return self._current is not None

    def current(self) -> Snapshot:
        """Return the last snapshot, unless it is too old."""
        if self._current is None:
            raise ListsUnavailable
        started, snapshot = self._current
        if self._clock() - started > MAX_AGE_SECONDS:
            raise ListsUnavailable
        return snapshot

    def refresh(self) -> None:
        """Replace both lists together. After a failure the old ones stay."""
        started = self._clock()  # Before as_of, so the age is never underestimated.
        try:
            self._current = (started, self._fetch())
        except Exception as exc:  # Whatever it is, this thread must go on.
            if not self._failing:  # Not every 10 seconds during an outage.
                _log.warning("cannot refresh the lists: %s", type(exc).__name__)
            self._failing = True
        else:
            if self._failing:
                _log.warning("the lists are refreshed again")
            self._failing = False

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        """Does not wait for a refresh that is running. It ends with the process."""
        self._stop.set()

    def _run(self) -> None:
        while not self._stop.is_set():
            self.refresh()
            self._stop.wait(REFRESH_SECONDS if self.loaded() else FIRST_RETRY_SECONDS)
