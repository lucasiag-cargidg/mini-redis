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

import fnmatch
import random
import threading
import time
from collections import OrderedDict, deque

from .resp import Error, SimpleString

WRONGTYPE = Error(
    "WRONGTYPE Operation against a key holding the wrong kind of value"
)

class SortedSet(dict):
    """member -> score mapping; a dict subclass so TYPE can tell it apart
    from a plain hash."""


# Python type -> Redis type name, for the TYPE command.
_TYPE_NAMES = {
    bytes: "string",
    dict: "hash",
    deque: "list",
    set: "set",
    SortedSet: "zset",
}

# Commands that mutate data and therefore belong in the AOF log.
WRITE_COMMANDS = {
    "SET", "SETEX", "PSETEX", "MSET", "APPEND", "INCR", "DECR", "INCRBY",
    "DECRBY", "DEL", "EXPIRE", "PEXPIREAT", "PERSIST", "FLUSHALL",
    "HSET", "HDEL", "HINCRBY", "LPUSH", "RPUSH", "LPOP", "RPOP",
    "SADD", "SREM", "ZADD", "ZREM", "ZINCRBY",
}


class Store:
    """A thread-safe dict with per-key expiration, like a tiny Redis."""

    def __init__(
        self,
        maxmemory: int = 0,
        maxmemory_policy: str = "allkeys-lru",
    ) -> None:
        # Values: bytes (string), dict (hash), deque (list), set, SortedSet.
        self._data: dict[bytes, object] = {}
        self._expires: dict[bytes, float] = {}  # key -> monotonic deadline
        self._lock = threading.RLock()
        # Persistence hooks, wired up by the server entry point.
        self.on_write = None        # callable(command) -> append to AOF
        self.aof_writer = None      # for BGREWRITEAOF
        self.snapshot_path = None   # for BGSAVE
        self._pending_records: list[list[bytes]] = []
        # LRU tracking: least-recently-used key first.
        self.maxmemory = maxmemory
        self.maxmemory_policy = maxmemory_policy
        self._access: OrderedDict[bytes, None] = OrderedDict()
        self.evicted_keys = 0
        # Optimistic locking for WATCH: bumped on every write to a key.
        self._versions: dict[bytes, int] = {}
        # Pub/Sub subscribers (connection objects owned by the server).
        self._subscribers: set = set()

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
            self._touch(key)
            return value
        if type(value) is not kind:
            return WRONGTYPE
        self._touch(key)
        return value

    def _drop_if_empty(self, key: bytes) -> None:
        value = self._data.get(key)
        if value is not None and not isinstance(value, bytes) and len(value) == 0:
            self._data.pop(key, None)
            self._expires.pop(key, None)

    @staticmethod
    def _arity(name: str) -> Error:
        return Error(f"ERR wrong number of arguments for '{name}' command")

    def _touch(self, key: bytes) -> None:
        self._access[key] = None
        self._access.move_to_end(key)

    def _forget(self, key: bytes) -> None:
        self._access.pop(key, None)

    def _bump(self, key: bytes) -> None:
        self._versions[key] = self._versions.get(key, 0) + 1

    def key_version(self, key: bytes) -> int:
        return self._versions.get(key, 0)

    def memory_used(self) -> int:
        """Rough in-memory footprint estimate, for maxmemory accounting."""
        total = 0
        for key, value in self._data.items():
            total += len(key) + 64  # per-key overhead, like Redis dictEntry
            if isinstance(value, bytes):
                total += len(value)
            elif isinstance(value, dict):
                total += sum(len(k) + len(str(v)) + 48 for k, v in value.items())
            elif isinstance(value, deque):
                total += sum(len(item) + 32 for item in value)
            elif isinstance(value, set):
                total += sum(len(item) + 48 for item in value)
        return total

    def _evict_if_needed(self) -> None:
        if not self.maxmemory or self.maxmemory_policy == "noeviction":
            return
        while self._data and self.memory_used() > self.maxmemory:
            victim = None
            for key in self._access:  # LRU first
                if key not in self._data:
                    continue
                if self.maxmemory_policy == "volatile-lru" and key not in self._expires:
                    continue
                victim = key
                break
            if victim is None:
                break
            self._data.pop(victim, None)
            self._expires.pop(victim, None)
            self._forget(victim)
            self._bump(victim)
            self.evicted_keys += 1

    def snapshot_records(self) -> list[list[bytes]]:
        """Minimal command list that rebuilds the current dataset.

        Used by BGREWRITEAOF and BGSAVE. Expirations become absolute
        PEXPIREAT timestamps so they survive a restart at the right moment.
        """
        records: list[list[bytes]] = []
        now_mono, now_wall = time.monotonic(), time.time()
        for key in list(self._data):
            self._purge_if_expired(key)
            value = self._data.get(key)
            if value is None:
                continue
            if isinstance(value, bytes):
                records.append([b"SET", key, value])
            elif isinstance(value, SortedSet):
                args = [b"ZADD", key]
                for member, score in value.items():
                    args.extend([repr(score).encode(), member])
                records.append(args)
            elif isinstance(value, dict):
                args = [b"HSET", key]
                for field, item in value.items():
                    args.extend([field, item])
                records.append(args)
            elif isinstance(value, deque):
                records.append([b"RPUSH", key, *value])
            elif isinstance(value, set):
                records.append([b"SADD", key, *value])
            deadline = self._expires.get(key)
            if deadline is not None:
                wall_ms = int((now_wall + (deadline - now_mono)) * 1000)
                records.append([b"PEXPIREAT", key, str(wall_ms).encode()])
        return records

    # -- pub/sub registry ---------------------------------------------------

    def add_subscriber(self, conn) -> None:
        with self._lock:
            self._subscribers.add(conn)

    def remove_subscriber(self, conn) -> None:
        with self._lock:
            self._subscribers.discard(conn)

    def publish(self, channel: bytes, message: bytes) -> int:
        receivers = 0
        with self._lock:
            subscribers = list(self._subscribers)
        for conn in subscribers:
            if channel in conn.channels:
                conn.deliver([b"message", channel, message])
                receivers += 1
            for pattern in list(conn.patterns):
                if fnmatch.fnmatchcase(channel, pattern):
                    conn.deliver([b"pmessage", pattern, channel, message])
                    receivers += 1
        return receivers

    # -- command dispatch -------------------------------------------------

    def execute(self, args: list[bytes], record: bool = True) -> object:
        with self._lock:
            return self._execute_locked(args, record)

    def execute_many(
        self,
        commands: list[list[bytes]],
        watched: dict[bytes, int] | None = None,
    ) -> list | None:
        """Run a transaction atomically; None if a WATCHed key changed."""
        with self._lock:
            if watched:
                for key, version in watched.items():
                    if self.key_version(key) != version:
                        return None
            return [self._execute_locked(cmd, record=True) for cmd in commands]

    def _execute_locked(self, args: list[bytes], record: bool) -> object:
        if not args:
            return Error("ERR empty command")
        name = args[0].decode(errors="replace").upper()
        handler = getattr(self, f"cmd_{name.lower()}", None)
        if handler is None:
            return Error(f"ERR unknown command '{name}'")
        if (
            record
            and name in WRITE_COMMANDS
            and self.maxmemory
            and self.maxmemory_policy == "noeviction"
            and self.memory_used() > self.maxmemory
        ):
            return Error("OOM command not allowed when used memory > 'maxmemory'")
        self._pending_records = []
        result = handler(args[1:])
        pending, self._pending_records = self._pending_records, []
        if record and name in WRITE_COMMANDS and not isinstance(result, Error):
            # A failed conditional SET (NX/XX) changed nothing; skip it.
            if not (name in ("SET", "SETEX", "PSETEX") and result is None):
                records = pending or [[name.encode(), *args[1:]]]
                if self.on_write is not None:
                    for entry in records:
                        self.on_write(entry)
                if len(args) > 1:
                    self._bump(args[1])
                if name == "DEL":
                    for key in args[2:]:
                        self._bump(key)
                self._evict_if_needed()
        return result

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
            self._forget(key)
        else:
            self._expires[key] = time.monotonic() + seconds
            wall_ms = int((time.time() + seconds) * 1000)
            self._pending_records = [[b"PEXPIREAT", key, str(wall_ms).encode()]]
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
        self._access.clear()
        return SimpleString("OK")

    def cmd_command(self, args: list[bytes]) -> object:
        # redis-cli asks for command docs on startup; an empty reply is fine.
        return []

    def cmd_info(self, args: list[bytes]) -> object:
        return (
            "# Server\r\n"
            "redis_version:mini-1.0.0\r\n"
            "redis_mode:standalone\r\n"
            "# Memory\r\n"
            f"used_memory:{self.memory_used()}\r\n"
            f"maxmemory:{self.maxmemory}\r\n"
            f"maxmemory_policy:{self.maxmemory_policy}\r\n"
            f"evicted_keys:{self.evicted_keys}\r\n"
            "# Keyspace\r\n"
            f"db0:keys={len(self._data)},expires={len(self._expires)}\r\n"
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
        self._touch(key)
        if deadline is not None:
            self._expires[key] = deadline
            wall_ms = int((time.time() + (deadline - time.monotonic())) * 1000)
            self._pending_records = [
                [b"SET", key, value],
                [b"PEXPIREAT", key, str(wall_ms).encode()],
            ]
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

    # -- more generic / string commands -------------------------------------

    def cmd_pexpireat(self, args: list[bytes]) -> object:
        if len(args) != 2:
            return self._arity("pexpireat")
        key = args[0]
        self._purge_if_expired(key)
        if key not in self._data:
            return 0
        try:
            wall_ms = int(args[1])
        except ValueError:
            return Error("ERR value is not an integer or out of range")
        remaining = wall_ms / 1000 - time.time()
        if remaining <= 0:
            self._data.pop(key, None)
            self._expires.pop(key, None)
            self._forget(key)
        else:
            self._expires[key] = time.monotonic() + remaining
        return 1

    def cmd_persist(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return self._arity("persist")
        self._purge_if_expired(args[0])
        if args[0] not in self._data:
            return 0
        return 1 if self._expires.pop(args[0], None) is not None else 0

    def cmd_pttl(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return self._arity("pttl")
        key = args[0]
        self._purge_if_expired(key)
        if key not in self._data:
            return -2
        deadline = self._expires.get(key)
        if deadline is None:
            return -1
        return max(0, int((deadline - time.monotonic()) * 1000))

    def cmd_dbsize(self, args: list[bytes]) -> object:
        for key in list(self._data):
            self._purge_if_expired(key)
        return len(self._data)

    def cmd_keys(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return self._arity("keys")
        pattern = args[0]
        result = []
        for key in list(self._data):
            self._purge_if_expired(key)
            if key in self._data and fnmatch.fnmatchcase(key, pattern):
                result.append(key)
        return result

    def cmd_scan(self, args: list[bytes]) -> object:
        # Simplified SCAN: cursor is an index into the sorted key list.
        if not args:
            return self._arity("scan")
        try:
            cursor = int(args[0])
        except ValueError:
            return Error("ERR invalid cursor")
        count = 10
        pattern = b"*"
        i = 1
        while i < len(args):
            option = args[i].decode(errors="replace").upper()
            if option == "COUNT" and i + 1 < len(args):
                count = int(args[i + 1])
                i += 2
            elif option == "MATCH" and i + 1 < len(args):
                pattern = args[i + 1]
                i += 2
            else:
                return Error("ERR syntax error")
        keys = sorted(self.cmd_keys([pattern]))
        batch = keys[cursor : cursor + count]
        next_cursor = cursor + count
        if next_cursor >= len(keys):
            next_cursor = 0
        return [str(next_cursor).encode(), batch]

    def cmd_randomkey(self, args: list[bytes]) -> object:
        keys = [k for k in list(self._data) if not self._purge_if_expired(k) and k in self._data]
        return random.choice(keys) if keys else None

    def cmd_mset(self, args: list[bytes]) -> object:
        if len(args) < 2 or len(args) % 2 != 0:
            return self._arity("mset")
        for i in range(0, len(args), 2):
            self._data[args[i]] = args[i + 1]
            self._expires.pop(args[i], None)
            self._touch(args[i])
        return SimpleString("OK")

    def cmd_mget(self, args: list[bytes]) -> object:
        if not args:
            return self._arity("mget")
        result = []
        for key in args:
            value = self._typed(key, bytes)
            result.append(value if isinstance(value, bytes) else None)
        return result

    def cmd_setex(self, args: list[bytes]) -> object:
        return self._setex(args, millis=False, name="setex")

    def cmd_psetex(self, args: list[bytes]) -> object:
        return self._setex(args, millis=True, name="psetex")

    def _setex(self, args: list[bytes], millis: bool, name: str) -> object:
        if len(args) != 3:
            return self._arity(name)
        try:
            amount = int(args[1])
        except ValueError:
            return Error("ERR value is not an integer or out of range")
        if amount <= 0:
            return Error(f"ERR invalid expire time in '{name}' command")
        seconds = amount / 1000 if millis else amount
        return self.cmd_set([args[0], args[2], b"PX", str(int(seconds * 1000)).encode()])

    def cmd_append(self, args: list[bytes]) -> object:
        if len(args) != 2:
            return self._arity("append")
        value = self._typed(args[0], bytes)
        if value is WRONGTYPE:
            return WRONGTYPE
        new_value = (value or b"") + args[1]
        self._data[args[0]] = new_value
        self._touch(args[0])
        return len(new_value)

    def cmd_strlen(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return self._arity("strlen")
        value = self._typed(args[0], bytes)
        if value is WRONGTYPE:
            return WRONGTYPE
        return len(value) if value is not None else 0

    def cmd_incrby(self, args: list[bytes]) -> object:
        return self._incrby(args, sign=1, name="incrby")

    def cmd_decrby(self, args: list[bytes]) -> object:
        return self._incrby(args, sign=-1, name="decrby")

    def _incrby(self, args: list[bytes], sign: int, name: str) -> object:
        if len(args) != 2:
            return self._arity(name)
        try:
            delta = int(args[1]) * sign
        except ValueError:
            return Error("ERR value is not an integer or out of range")
        value = self._typed(args[0], bytes)
        if value is WRONGTYPE:
            return WRONGTYPE
        try:
            current = int(value or b"0") + delta
        except ValueError:
            return Error("ERR value is not an integer or out of range")
        self._data[args[0]] = str(current).encode()
        self._touch(args[0])
        return current

    def cmd_publish(self, args: list[bytes]) -> object:
        if len(args) != 2:
            return self._arity("publish")
        return self.publish(args[0], args[1])

    def cmd_bgrewriteaof(self, args: list[bytes]) -> object:
        if self.aof_writer is None:
            return Error("ERR AOF is not enabled")
        self.aof_writer.rewrite(self.snapshot_records())
        return SimpleString("Background append only file rewriting started")

    def cmd_bgsave(self, args: list[bytes]) -> object:
        if not self.snapshot_path:
            return Error("ERR snapshot is not configured")
        from .aof import write_snapshot

        write_snapshot(self.snapshot_path, self.snapshot_records())
        return SimpleString("Background saving started")

    def cmd_save(self, args: list[bytes]) -> object:
        result = self.cmd_bgsave(args)
        return SimpleString("OK") if not isinstance(result, Error) else result

    def cmd_lastsave(self, args: list[bytes]) -> object:
        return int(time.time())

    # -- sorted set commands --------------------------------------------------

    @staticmethod
    def _format_score(score: float) -> bytes:
        return str(int(score)).encode() if score == int(score) else repr(score).encode()

    def cmd_zadd(self, args: list[bytes]) -> object:
        if len(args) < 3 or len(args) % 2 == 0:
            return self._arity("zadd")
        pairs = []
        for i in range(1, len(args), 2):
            try:
                pairs.append((float(args[i]), args[i + 1]))
            except ValueError:
                return Error("ERR value is not a valid float")
        zset = self._typed(args[0], SortedSet, create=True)
        if zset is WRONGTYPE:
            return WRONGTYPE
        added = 0
        for score, member in pairs:
            if member not in zset:
                added += 1
            zset[member] = score
        return added

    def cmd_zscore(self, args: list[bytes]) -> object:
        if len(args) != 2:
            return self._arity("zscore")
        zset = self._typed(args[0], SortedSet)
        if zset is WRONGTYPE:
            return WRONGTYPE
        if zset is None or args[1] not in zset:
            return None
        return self._format_score(zset[args[1]])

    def cmd_zrem(self, args: list[bytes]) -> object:
        if len(args) < 2:
            return self._arity("zrem")
        zset = self._typed(args[0], SortedSet)
        if zset is WRONGTYPE:
            return WRONGTYPE
        if zset is None:
            return 0
        removed = sum(1 for m in args[1:] if zset.pop(m, None) is not None)
        self._drop_if_empty(args[0])
        return removed

    def cmd_zcard(self, args: list[bytes]) -> object:
        if len(args) != 1:
            return self._arity("zcard")
        zset = self._typed(args[0], SortedSet)
        if zset is WRONGTYPE:
            return WRONGTYPE
        return len(zset) if zset is not None else 0

    def _zsorted(self, zset: SortedSet, reverse: bool = False):
        return sorted(zset.items(), key=lambda kv: (kv[1], kv[0]), reverse=reverse)

    def cmd_zrange(self, args: list[bytes]) -> object:
        return self._zrange(args, reverse=False, name="zrange")

    def cmd_zrevrange(self, args: list[bytes]) -> object:
        return self._zrange(args, reverse=True, name="zrevrange")

    def _zrange(self, args: list[bytes], reverse: bool, name: str) -> object:
        if len(args) not in (3, 4):
            return self._arity(name)
        with_scores = len(args) == 4 and args[3].upper() == b"WITHSCORES"
        if len(args) == 4 and not with_scores:
            return Error("ERR syntax error")
        zset = self._typed(args[0], SortedSet)
        if zset is WRONGTYPE:
            return WRONGTYPE
        if zset is None:
            return []
        try:
            start, stop = int(args[1]), int(args[2])
        except ValueError:
            return Error("ERR value is not an integer or out of range")
        items = self._zsorted(zset, reverse=reverse)
        n = len(items)
        if start < 0:
            start = max(n + start, 0)
        if stop < 0:
            stop = n + stop
        if start > stop or start >= n or stop < 0:
            return []
        result: list[bytes] = []
        for member, score in items[start : min(stop, n - 1) + 1]:
            result.append(member)
            if with_scores:
                result.append(self._format_score(score))
        return result

    def cmd_zincrby(self, args: list[bytes]) -> object:
        if len(args) != 3:
            return self._arity("zincrby")
        try:
            delta = float(args[1])
        except ValueError:
            return Error("ERR value is not a valid float")
        zset = self._typed(args[0], SortedSet, create=True)
        if zset is WRONGTYPE:
            return WRONGTYPE
        zset[args[2]] = zset.get(args[2], 0.0) + delta
        return self._format_score(zset[args[2]])

    def cmd_zrank(self, args: list[bytes]) -> object:
        if len(args) != 2:
            return self._arity("zrank")
        zset = self._typed(args[0], SortedSet)
        if zset is WRONGTYPE:
            return WRONGTYPE
        if zset is None or args[1] not in zset:
            return None
        members = [member for member, _ in self._zsorted(zset)]
        return members.index(args[1])
