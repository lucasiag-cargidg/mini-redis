"""The in-memory key/value store and command execution.

This module knows nothing about sockets or RESP. It receives a command as a
list of byte strings (``[b"SET", b"name", b"neo"]``) and returns a Python
value that the server layer encodes back to the client. Keeping the store
separate from networking makes it easy to unit-test.

Stage 2 adds Redis's collection types on top of plain strings:

- Hash:  a dict inside the dict  (user profile: name/age/city)
- List:  an ordered queue        (task queue, recent activity feed)
- Set:   unordered, no duplicates (tags, "who liked this post")

Every key holds exactly one type. Using a command on the wrong type is an
error (``WRONGTYPE``), just like real Redis. Empty collections delete
themselves: a hash with no fields does not exist.
"""

from __future__ import annotations

import threading
import time
from collections import deque

from .resp import Error, SimpleString

WRONGTYPE = Error(
    "WRONGTYPE Operation against a key holding the wrong kind of value"
)

# Python type -> Redis type name, for the TYPE command.
_TYPE_NAMES = {bytes: "string", dict: "hash", deque: "list", set: "set"}


class Store:
    """A thread-safe dict with per-key expiration, like a tiny Redis."""

    def __init__(self) -> None:
        # Values are bytes (string), dict (hash), deque (list) or set.
        self._data: dict[bytes, object] = {}
        self._expires: dict[bytes, float] = {}  # key -> monotonic deadline
        self._lock = threading.Lock()

    # -- internal helpers -------------------------------------------------

    def _purge_if_expired(self, key: bytes) -> None:
        deadline = self._expires.get(key)
        if deadline is not None and time.monotonic() >= deadline:
            self._data.pop(key, None)
            self._expires.pop(key, None)

    def _typed(self, key: bytes, kind: type, create: bool = False):
        """Return the value at key if it has the expected type.

        Returns None when the key is missing (creating an empty collection
        first when ``create`` is set), or the WRONGTYPE error when the key
        holds a different type.
        """
        self._purge_if_expired(key)
        value = self._data.get(key)
        if value is None:
            if not create:
                return None
            value = kind()
            self._data[key] = value
            return value
        if not isinstance(value, kind):
            return WRONGTYPE
        return value

    def _drop_if_empty(self, key: bytes) -> None:
        value = self._data.get(key)
        if value is not None and not isinstance(value, bytes) and len(value) == 0:
            self._data.pop(key, None)
            self._expires.pop(key, None)

    @staticmethod
    def _arity(name: str) -> Error:
        return Error(f"ERR wrong number of arguments for '{name}' command")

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

    # -- generic commands ---------------------------------------------------

    def cmd_ping(self, args: list[bytes]) -> object:
        if len(args) == 0:
            return SimpleString("PONG")
        if len(args) == 1:
            return args[0]
        return self._arity("ping")

    def cmd_echo(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return self._arity("echo")
        return args[0]

    def cmd_del(self, args: list[bytes]) -> object:
        if not args:
            return self._arity("del")
        removed = 0
        for key in args:
            self._purge_if_expired(key)
            if self._data.pop(key, None) is not None:
                self._expires.pop(key, None)
                removed += 1
        return removed

    def cmd_exists(self, args: list[bytes]) -> object:
        if not args:
            return self._arity("exists")
        count = 0
        for key in args:
            self._purge_if_expired(key)
            if key in self._data:
                count += 1
        return count

    def cmd_expire(self, args: list[bytes]) -> object:
        if len(args) != 2:
            return self._arity("expire")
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
            return self._arity("ttl")
        key = args[0]
        self._purge_if_expired(key)
        if key not in self._data:
            return -2
        deadline = self._expires.get(key)
        if deadline is None:
            return -1
        return max(0, int(deadline - time.monotonic()))

    def cmd_type(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return self._arity("type")
        self._purge_if_expired(args[0])
        value = self._data.get(args[0])
        if value is None:
            return SimpleString("none")
        return SimpleString(_TYPE_NAMES[type(value)])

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
            "redis_version:mini-0.2.0\r\n"
            f"db0:keys={len(self._data)}\r\n"
        ).encode()

    # -- string commands ----------------------------------------------------

    def cmd_set(self, args: list[bytes]) -> object:
        if len(args) < 2:
            return self._arity("set")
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
        # SET overwrites any type, like real Redis.
        self._data[key] = value
        if deadline is not None:
            self._expires[key] = deadline
        else:
            self._expires.pop(key, None)
        return SimpleString("OK")

    def cmd_get(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return self._arity("get")
        value = self._typed(args[0], bytes)
        return value  # bytes, None, or WRONGTYPE

    def cmd_incr(self, args: list[bytes]) -> object:
        return self._incr_by(args, 1, "incr")

    def cmd_decr(self, args: list[bytes]) -> object:
        return self._incr_by(args, -1, "decr")

    def _incr_by(self, args: list[bytes], delta: int, name: str) -> object:
        if len(args) != 1:
            return self._arity(name)
        key = args[0]
        value = self._typed(key, bytes)
        if value is WRONGTYPE:
            return WRONGTYPE
        try:
            current = int(value or b"0")
        except ValueError:
            return Error("ERR value is not an integer or out of range")
        current += delta
        self._data[key] = str(current).encode()
        return current

    # -- hash commands ------------------------------------------------------

    def cmd_hset(self, args: list[bytes]) -> object:
        if len(args) < 3 or len(args) % 2 == 0:
            return self._arity("hset")
        hash_ = self._typed(args[0], dict, create=True)
        if hash_ is WRONGTYPE:
            return WRONGTYPE
        added = 0
        for i in range(1, len(args), 2):
            if args[i] not in hash_:
                added += 1
            hash_[args[i]] = args[i + 1]
        return added

    def cmd_hget(self, args: list[bytes]) -> object:
        if len(args) != 2:
            return self._arity("hget")
        hash_ = self._typed(args[0], dict)
        if hash_ is WRONGTYPE or hash_ is None:
            return WRONGTYPE if hash_ is WRONGTYPE else None
        return hash_.get(args[1])

    def cmd_hmget(self, args: list[bytes]) -> object:
        if len(args) < 2:
            return self._arity("hmget")
        hash_ = self._typed(args[0], dict)
        if hash_ is WRONGTYPE:
            return WRONGTYPE
        if hash_ is None:
            return [None] * (len(args) - 1)
        return [hash_.get(field) for field in args[1:]]

    def cmd_hgetall(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return self._arity("hgetall")
        hash_ = self._typed(args[0], dict)
        if hash_ is WRONGTYPE:
            return WRONGTYPE
        if hash_ is None:
            return []
        result: list[bytes] = []
        for field, value in hash_.items():
            result.extend([field, value])
        return result

    def cmd_hdel(self, args: list[bytes]) -> object:
        if len(args) < 2:
            return self._arity("hdel")
        hash_ = self._typed(args[0], dict)
        if hash_ is WRONGTYPE:
            return WRONGTYPE
        if hash_ is None:
            return 0
        removed = sum(1 for field in args[1:] if hash_.pop(field, None) is not None)
        self._drop_if_empty(args[0])
        return removed

    def cmd_hexists(self, args: list[bytes]) -> object:
        if len(args) != 2:
            return self._arity("hexists")
        hash_ = self._typed(args[0], dict)
        if hash_ is WRONGTYPE:
            return WRONGTYPE
        return 1 if hash_ is not None and args[1] in hash_ else 0

    def cmd_hlen(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return self._arity("hlen")
        hash_ = self._typed(args[0], dict)
        if hash_ is WRONGTYPE:
            return WRONGTYPE
        return len(hash_) if hash_ is not None else 0

    def cmd_hkeys(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return self._arity("hkeys")
        hash_ = self._typed(args[0], dict)
        if hash_ is WRONGTYPE:
            return WRONGTYPE
        return list(hash_.keys()) if hash_ is not None else []

    def cmd_hvals(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return self._arity("hvals")
        hash_ = self._typed(args[0], dict)
        if hash_ is WRONGTYPE:
            return WRONGTYPE
        return list(hash_.values()) if hash_ is not None else []

    def cmd_hincrby(self, args: list[bytes]) -> object:
        if len(args) != 3:
            return self._arity("hincrby")
        try:
            delta = int(args[2])
        except ValueError:
            return Error("ERR value is not an integer or out of range")
        hash_ = self._typed(args[0], dict, create=True)
        if hash_ is WRONGTYPE:
            return WRONGTYPE
        try:
            current = int(hash_.get(args[1], b"0"))
        except ValueError:
            return Error("ERR hash value is not an integer")
        current += delta
        hash_[args[1]] = str(current).encode()
        return current

    # -- list commands ------------------------------------------------------

    def cmd_lpush(self, args: list[bytes]) -> object:
        return self._push(args, left=True, name="lpush")

    def cmd_rpush(self, args: list[bytes]) -> object:
        return self._push(args, left=False, name="rpush")

    def _push(self, args: list[bytes], left: bool, name: str) -> object:
        if len(args) < 2:
            return self._arity(name)
        list_ = self._typed(args[0], deque, create=True)
        if list_ is WRONGTYPE:
            return WRONGTYPE
        for value in args[1:]:
            if left:
                list_.appendleft(value)
            else:
                list_.append(value)
        return len(list_)

    def cmd_lpop(self, args: list[bytes]) -> object:
        return self._pop(args, left=True, name="lpop")

    def cmd_rpop(self, args: list[bytes]) -> object:
        return self._pop(args, left=False, name="rpop")

    def _pop(self, args: list[bytes], left: bool, name: str) -> object:
        if len(args) not in (1, 2):
            return self._arity(name)
        list_ = self._typed(args[0], deque)
        if list_ is WRONGTYPE:
            return WRONGTYPE
        if list_ is None:
            return None
        if len(args) == 1:
            value = list_.popleft() if left else list_.pop()
            self._drop_if_empty(args[0])
            return value
        try:
            count = int(args[1])
        except ValueError:
            return Error("ERR value is not an integer or out of range")
        if count < 0:
            return Error("ERR value is out of range, must be positive")
        result = []
        for _ in range(min(count, len(list_))):
            result.append(list_.popleft() if left else list_.pop())
        self._drop_if_empty(args[0])
        return result

    def cmd_llen(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return self._arity("llen")
        list_ = self._typed(args[0], deque)
        if list_ is WRONGTYPE:
            return WRONGTYPE
        return len(list_) if list_ is not None else 0

    def cmd_lrange(self, args: list[bytes]) -> object:
        if len(args) != 3:
            return self._arity("lrange")
        list_ = self._typed(args[0], deque)
        if list_ is WRONGTYPE:
            return WRONGTYPE
        if list_ is None:
            return []
        try:
            start, stop = int(args[1]), int(args[2])
        except ValueError:
            return Error("ERR value is not an integer or out of range")
        items = list(list_)
        n = len(items)
        if start < 0:
            start = max(n + start, 0)
        if stop < 0:
            stop = n + stop
        if start > stop or start >= n or stop < 0:
            return []
        return items[start : min(stop, n - 1) + 1]

    def cmd_lindex(self, args: list[bytes]) -> object:
        if len(args) != 2:
            return self._arity("lindex")
        list_ = self._typed(args[0], deque)
        if list_ is WRONGTYPE:
            return WRONGTYPE
        if list_ is None:
            return None
        try:
            index = int(args[1])
        except ValueError:
            return Error("ERR value is not an integer or out of range")
        if index < 0:
            index += len(list_)
        if index < 0 or index >= len(list_):
            return None
        return list_[index]

    # -- set commands -------------------------------------------------------

    def cmd_sadd(self, args: list[bytes]) -> object:
        if len(args) < 2:
            return self._arity("sadd")
        set_ = self._typed(args[0], set, create=True)
        if set_ is WRONGTYPE:
            return WRONGTYPE
        before = len(set_)
        set_.update(args[1:])
        return len(set_) - before

    def cmd_srem(self, args: list[bytes]) -> object:
        if len(args) < 2:
            return self._arity("srem")
        set_ = self._typed(args[0], set)
        if set_ is WRONGTYPE:
            return WRONGTYPE
        if set_ is None:
            return 0
        removed = 0
        for member in args[1:]:
            if member in set_:
                set_.discard(member)
                removed += 1
        self._drop_if_empty(args[0])
        return removed

    def cmd_smembers(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return self._arity("smembers")
        set_ = self._typed(args[0], set)
        if set_ is WRONGTYPE:
            return WRONGTYPE
        return list(set_) if set_ is not None else []

    def cmd_sismember(self, args: list[bytes]) -> object:
        if len(args) != 2:
            return self._arity("sismember")
        set_ = self._typed(args[0], set)
        if set_ is WRONGTYPE:
            return WRONGTYPE
        return 1 if set_ is not None and args[1] in set_ else 0

    def cmd_scard(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return self._arity("scard")
        set_ = self._typed(args[0], set)
        if set_ is WRONGTYPE:
            return WRONGTYPE
        return len(set_) if set_ is not None else 0

    def cmd_sinter(self, args: list[bytes]) -> object:
        return self._set_op(args, "sinter")

    def cmd_sunion(self, args: list[bytes]) -> object:
        return self._set_op(args, "sunion")

    def _set_op(self, args: list[bytes], name: str) -> object:
        if not args:
            return self._arity(name)
        sets = []
        for key in args:
            set_ = self._typed(key, set)
            if set_ is WRONGTYPE:
                return WRONGTYPE
            sets.append(set_ if set_ is not None else set())
        if name == "sinter":
            result = set.intersection(*sets) if sets else set()
        else:
            result = set.union(*sets) if sets else set()
        return list(result)
