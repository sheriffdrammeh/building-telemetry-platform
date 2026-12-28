"""A file whose age shows whether the consumer still makes progress.

Only the consumer's own work may call beat(). A timer thread would keep the file
fresh while the receiver hangs, which is exactly what the file must reveal.
"""

import time
from collections.abc import Callable
from pathlib import Path

# One write per second is plenty, however fast events arrive.
_MIN_SECONDS_BETWEEN_WRITES = 1.0


class Heartbeat:
    def __init__(
        self, path: str, *, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._path = Path(path)
        self._clock = clock
        # A restarted container finds the file of its hung predecessor. Without
        # this first write, that old file would get the new container killed too.
        self._path.touch()
        self._written_at = clock()

    def beat(self) -> None:
        now = self._clock()
        if now - self._written_at >= _MIN_SECONDS_BETWEEN_WRITES:
            self._path.touch()
            self._written_at = now
