"""AOF (append-only file) persistence.

Every write command is appended to a log file in RESP format — the exact
same bytes clients send. On startup the log is replayed command by command
to rebuild the dataset, exactly like real Redis.

Durability vs speed is controlled by the fsync policy, mirroring Redis:

- ``always``:   fsync after every write (safest, slowest)
- ``everysec``: fsync once per second (Redis default; lose at most ~1s)
- ``no``:       let the OS decide (fastest, riskiest)
"""

from __future__ import annotations

import os
import threading
import time

from .resp import encode, try_parse_command


class AOFWriter:
    """Appends write commands to the AOF file."""

    def __init__(self, path: str, fsync_policy: str = "everysec") -> None:
        self.path = path
        self.fsync_policy = fsync_policy
        self._file = open(path, "ab")
        self._lock = threading.Lock()
        self._last_fsync = time.monotonic()

    def append(self, command: list[bytes]) -> None:
        with self._lock:
            self._file.write(encode(command))
            self._file.flush()
            now = time.monotonic()
            if self.fsync_policy == "always" or (
                self.fsync_policy == "everysec" and now - self._last_fsync >= 1
            ):
                os.fsync(self._file.fileno())
                self._last_fsync = now

    def rewrite(self, records: list[list[bytes]]) -> None:
        """Replace the log with the minimal commands rebuilding current state.

        Written to a temp file and atomically renamed over the old log, so a
        crash mid-rewrite cannot corrupt the original (BGREWRITEAOF).
        """
        tmp_path = self.path + ".tmp"
        with open(tmp_path, "wb") as tmp:
            for record in records:
                tmp.write(encode(record))
            tmp.flush()
            os.fsync(tmp.fileno())
        with self._lock:
            self._file.close()
            os.replace(tmp_path, self.path)
            self._file = open(self.path, "ab")

    def close(self) -> None:
        with self._lock:
            self._file.flush()
            os.fsync(self._file.fileno())
            self._file.close()


def load_aof(path: str, store) -> int:
    """Replay an AOF/snapshot file into ``store``; return commands applied.

    A truncated tail (crash mid-write) is tolerated: complete commands are
    applied and the partial last command is ignored, like Redis's
    ``aof-load-truncated`` default.
    """
    if not os.path.exists(path):
        return 0
    with open(path, "rb") as file:
        buffer = file.read()
    applied = 0
    while buffer:
        try:
            command, consumed = try_parse_command(buffer)
        except Exception:
            break  # corrupt tail: keep what we have
        if command is None:
            break  # truncated tail
        buffer = buffer[consumed:]
        if command:
            store.execute(command, record=False)
            applied += 1
    return applied


def write_snapshot(path: str, records: list[list[bytes]]) -> None:
    """Write a point-in-time snapshot (BGSAVE), atomically via rename."""
    tmp_path = path + ".tmp"
    with open(tmp_path, "wb") as tmp:
        for record in records:
            tmp.write(encode(record))
        tmp.flush()
        os.fsync(tmp.fileno())
    os.replace(tmp_path, path)
