# mini-redis

A from-scratch reimplementation of a tiny subset of [Redis](https://redis.io),
written in pure Python (standard library only, zero dependencies).

Built to understand how Redis actually works under the hood: the RESP wire
protocol, TCP connection handling, in-memory data structures, key expiration,
and concurrency — by writing each piece by hand instead of using a library.

> 中文学习笔记和开发路线图见 [docs/ROADMAP.md](docs/ROADMAP.md)。

## Quick start

```bash
git clone <this-repo>
cd mini-redis
PYTHONPATH=src python3 -m mini_redis --port 6379
```

Then talk to it with the real `redis-cli`, or with netcat/telnet:

```bash
$ redis-cli -p 6379
127.0.0.1:6379> PING
PONG
127.0.0.1:6379> SET name neo
OK
127.0.0.1:6379> GET name
"neo"
127.0.0.1:6379> INCR visits
(integer) 1
127.0.0.1:6379> SET code 123456 EX 60
OK
127.0.0.1:6379> TTL code
(integer) 59
```

## Supported commands

| Command | Notes |
| --- | --- |
| `PING [message]`, `ECHO message` | connectivity checks |
| `SET key value [EX seconds \| PX ms] [NX \| XX]` | with expiration & conditional set |
| `GET key` | returns nil when missing/expired |
| `DEL key [key ...]`, `EXISTS key [key ...]` | multi-key |
| `EXPIRE key seconds`, `TTL key` | key expiration |
| `INCR key`, `DECR key` | atomic counters |
| `TYPE key`, `FLUSHALL`, `INFO` | introspection |

Both RESP arrays (what real clients send) and inline commands
(`PING\r\n`, for telnet) are accepted.

## How it works

```
redis-cli ──TCP──▶ server.py ──▶ resp.py ──▶ store.py
                   accept &      decode       execute command
                   thread per    RESP bytes   against dict +
                   connection    to args      expiration table
                        ▲                        │
                        └────── encode reply ◀───┘
```

- **`resp.py`** — RESP protocol encoder/decoder. Commands arrive as arrays of
  length-prefixed bulk strings, which makes them binary-safe.
- **`store.py`** — the data itself: a thread-safe dict plus a table of
  expiration deadlines. Expired keys are purged lazily on access, the same
  strategy Redis uses alongside periodic sampling.
- **`server.py`** — a TCP server with one thread per connection. (Real Redis
  uses a single-threaded event loop; migrating to one is on the roadmap.)

## Tests

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
```

20 tests cover RESP encoding/decoding, command semantics, expiration, and an
end-to-end round trip over a real TCP socket.

## Roadmap

- [x] RESP protocol + TCP server + string commands + TTL
- [ ] Hash / List / Set data types (`HSET`, `LPUSH`, `SADD`, ...)
- [ ] AOF persistence: append-only log + replay on startup
- [ ] RDB-style snapshots
- [ ] Pub/Sub
- [ ] Transactions (`MULTI` / `EXEC`)
- [ ] Replace thread-per-connection with a single-threaded event loop (`selectors`)
- [ ] Benchmark against real Redis with `redis-benchmark`
- [ ] LRU eviction with `maxmemory`

## License

MIT
