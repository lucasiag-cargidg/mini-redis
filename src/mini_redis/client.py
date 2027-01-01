"""A tiny synchronous Python client for mini-redis (and real Redis).

    from mini_redis.client import Client
    r = Client()
    r.set("name", "neo")
    r.get("name")          # b"neo"
    r.hset("user:1", "age", 30)
    r.zadd("leaderboard", 100, "alice")

Any command works via ``execute``; common ones have typed helpers.
"""

from __future__ import annotations

import socket

from .resp import Error, decode, encode


class RedisError(Exception):
    pass


class Client:
    def __init__(self, host: str = "127.0.0.1", port: int = 6379, timeout: float = 5.0):
        self._sock = socket.create_connection((host, port), timeout=timeout)
        self._file = self._sock.makefile("rb")

    def execute(self, *args: object):
        parts = [
            arg if isinstance(arg, bytes) else str(arg).encode() for arg in args
        ]
        self._sock.sendall(encode(parts))
        reply = decode(self._file)
        if isinstance(reply, Error):
            raise RedisError(str(reply))
        return reply

    def pipeline(self, commands: list[tuple]) -> list:
        """Send many commands at once, then read all replies (much faster)."""
        payload = b"".join(
            encode([a if isinstance(a, bytes) else str(a).encode() for a in cmd])
            for cmd in commands
        )
        self._sock.sendall(payload)
        return [decode(self._file) for _ in commands]

    def close(self) -> None:
        self._file.close()
        self._sock.close()

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # -- typed helpers -------------------------------------------------------

    def ping(self):
        return self.execute("PING")

    def set(self, key, value, ex: int | None = None, nx: bool = False):
        args: list = ["SET", key, value]
        if ex is not None:
            args += ["EX", ex]
        if nx:
            args.append("NX")
        return self.execute(*args)

    def get(self, key):
        return self.execute("GET", key)

    def delete(self, *keys):
        return self.execute("DEL", *keys)

    def incr(self, key):
        return self.execute("INCR", key)

    def expire(self, key, seconds: int):
        return self.execute("EXPIRE", key, seconds)

    def ttl(self, key):
        return self.execute("TTL", key)

    def hset(self, key, field, value):
        return self.execute("HSET", key, field, value)

    def hgetall(self, key) -> dict:
        flat = self.execute("HGETALL", key)
        return dict(zip(flat[::2], flat[1::2]))

    def rpush(self, key, *values):
        return self.execute("RPUSH", key, *values)

    def lpop(self, key):
        return self.execute("LPOP", key)

    def sadd(self, key, *members):
        return self.execute("SADD", key, *members)

    def zadd(self, key, score, member):
        return self.execute("ZADD", key, score, member)

    def zrevrange(self, key, start=0, stop=-1, withscores=False):
        args = ["ZREVRANGE", key, start, stop]
        if withscores:
            args.append("WITHSCORES")
        return self.execute(*args)

    def publish(self, channel, message):
        return self.execute("PUBLISH", channel, message)
