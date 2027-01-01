"""The in-memory key/value store and command execution.

This module knows nothing about sockets or RESP. It receives a command as a
list of byte strings (``[b"SET", b"name", b"neo"]``) and returns a Python
value that the server layer encodes back to the client. Keeping the store
separate from networking makes it easy to unit-test.
"""

from __future__ import annotations

import threading
import time

from .resp import Error, SimpleString


class Store:
    """A thread-safe dict with per-key expiration, like a tiny Redis."""

    def __init__(self) -> None:
        self._data: dict[bytes, bytes] = {}
        self._expires: dict[bytes, float] = {}  # key -> monotonic deadline
        self._lock = threading.Lock()

    # -- internal helpers -------------------------------------------------

    def _purge_if_expired(self, key: bytes) -> None:
        deadline = self._expires.get(key)
        if deadline is not None and time.monotonic() >= deadline:
            self._data.pop(key, None)
            self._expires.pop(key, None)

    # -- command dispatch -------------------------------------------------

    def execute(self, args: list[bytes]) -> object:
        if not args:
            return Error("ERR empty command")
        name = args[0].decode(errors="replace").upper()
        handler = getattr(self, f"cmd_{name.lower()}", None)
        if handler is None:
            return Error(f"ERR unknown command '{name}'")
        with self._lock:
            return handler(args[1:])

    # -- commands ---------------------------------------------------------

    def cmd_ping(self, args: list[bytes]) -> object:
        if len(args) == 0:
            return SimpleString("PONG")
        if len(args) == 1:
            return args[0]
        return Error("ERR wrong number of arguments for 'ping' command")

    def cmd_echo(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return Error("ERR wrong number of arguments for 'echo' command")
        return args[0]

    def cmd_set(self, args: list[bytes]) -> object:
        if len(args) < 2:
            return Error("ERR wrong number of arguments for 'set' command")
        key, value = args[0], args[1]
        deadline: float | None = None
        nx = xx = False
        i = 2
        while i < len(args):
            option = args[i].decode(errors="replace").upper()
            if option in ("EX", "PX"):
                if i + 1 >= len(args):
                    return Error("ERR syntax error")
                try:
                    amount = int(args[i + 1])
                except ValueError:
                    return Error("ERR value is not an integer or out of range")
                if amount <= 0:
                    return Error("ERR invalid expire time in 'set' command")
                seconds = amount if option == "EX" else amount / 1000
                deadline = time.monotonic() + seconds
                i += 2
            elif option == "NX":
                nx = True
                i += 1
            elif option == "XX":
                xx = True
                i += 1
            else:
                return Error("ERR syntax error")

        self._purge_if_expired(key)
        exists = key in self._data
        if (nx and exists) or (xx and not exists):
            return None
        self._data[key] = value
        if deadline is not None:
            self._expires[key] = deadline
        else:
            self._expires.pop(key, None)
        return SimpleString("OK")

    def cmd_get(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return Error("ERR wrong number of arguments for 'get' command")
        self._purge_if_expired(args[0])
        return self._data.get(args[0])

    def cmd_del(self, args: list[bytes]) -> object:
        if not args:
            return Error("ERR wrong number of arguments for 'del' command")
        removed = 0
        for key in args:
            self._purge_if_expired(key)
            if self._data.pop(key, None) is not None:
                self._expires.pop(key, None)
                removed += 1
        return removed

    def cmd_exists(self, args: list[bytes]) -> object:
        if not args:
            return Error("ERR wrong number of arguments for 'exists' command")
        count = 0
        for key in args:
            self._purge_if_expired(key)
            if key in self._data:
                count += 1
        return count

    def cmd_expire(self, args: list[bytes]) -> object:
        if len(args) != 2:
            return Error("ERR wrong number of arguments for 'expire' command")
        key = args[0]
        self._purge_if_expired(key)
        if key not in self._data:
            return 0
        try:
            seconds = int(args[1])
        except ValueError:
            return Error("ERR value is not an integer or out of range")
        if seconds <= 0:
            self._data.pop(key, None)
            self._expires.pop(key, None)
        else:
            self._expires[key] = time.monotonic() + seconds
        return 1

    def cmd_ttl(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return Error("ERR wrong number of arguments for 'ttl' command")
        key = args[0]
        self._purge_if_expired(key)
        if key not in self._data:
            return -2
        deadline = self._expires.get(key)
        if deadline is None:
            return -1
        return max(0, int(deadline - time.monotonic()))

    def cmd_incr(self, args: list[bytes]) -> object:
        return self._incr_by(args, 1, "incr")

    def cmd_decr(self, args: list[bytes]) -> object:
        return self._incr_by(args, -1, "decr")

    def _incr_by(self, args: list[bytes], delta: int, name: str) -> object:
        if len(args) != 1:
            return Error(f"ERR wrong number of arguments for '{name}' command")
        key = args[0]
        self._purge_if_expired(key)
        try:
            current = int(self._data.get(key, b"0"))
        except ValueError:
            return Error("ERR value is not an integer or out of range")
        current += delta
        self._data[key] = str(current).encode()
        return current

    def cmd_type(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return Error("ERR wrong number of arguments for 'type' command")
        self._purge_if_expired(args[0])
        return SimpleString("string" if args[0] in self._data else "none")

    def cmd_flushall(self, args: list[bytes]) -> object:
        self._data.clear()
        self._expires.clear()
        return SimpleString("OK")

    def cmd_command(self, args: list[bytes]) -> object:
        # redis-cli asks for command docs on startup; an empty reply is fine.
        return []

    def cmd_info(self, args: list[bytes]) -> object:
        return (
            "# Server\r\n"
            "redis_version:mini-0.1.0\r\n"
            f"db0:keys={len(self._data)}\r\n"
        ).encode()
