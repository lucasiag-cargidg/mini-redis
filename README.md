# mini-redis

A from-scratch reimplementation of a Redis subset in **pure Python**
(standard library only, zero dependencies) — RESP protocol, single-threaded
event loop, five data types, AOF persistence, Pub/Sub, transactions, and LRU
eviction. Real `redis-cli` and Redis clients can connect to it.

> 中文学习笔记见 [docs/ROADMAP.md](docs/ROADMAP.md) 和
> [docs/LESSON-03.md](docs/LESSON-03.md)（最终版全景讲解）。

## What is it for?

Redis is the in-memory data store behind login sessions, verification codes,
API rate limiting, leaderboards, task queues, and cache layers at almost
every internet company. This project rebuilds its core from scratch so each
mechanism can be read, run, and explained — and it is usable as-is for
learning, prototyping, and small tools. Runnable scenarios live in
[`examples/`](examples/): cache + verification codes, rate limiting,
leaderboard, task queue, and Pub/Sub push.

## Quick start

```bash
git clone https://github.com/lucasiag-cargidg/mini-redis
cd mini-redis

# plain in-memory server
PYTHONPATH=src python3 -m mini_redis --port 6379

# with AOF persistence (data survives restarts)
PYTHONPATH=src python3 -m mini_redis --appendonly yes

# as an LRU cache capped at 100 MB
PYTHONPATH=src python3 -m mini_redis --maxmemory 100mb

# or with Docker
docker compose up --build
```

Talk to it with real `redis-cli`, telnet, or the bundled Python client:

```python
from mini_redis.client import Client

r = Client()
r.set("code", "123456", ex=60)        # verification code, expires in 60s
r.hset("user:1", "name", "neo")       # hash profile
r.zadd("leaderboard", 1500, "carol")  # sorted-set leaderboard
r.publish("news", "hello")            # pub/sub push
```

## Features

| Area | Implemented |
| --- | --- |
| Protocol | RESP2 (binary-safe), inline commands, pipelining |
| Data types | String, Hash, List, Set, Sorted Set — with `WRONGTYPE` checks |
| Expiration | `EXPIRE`/`PEXPIREAT`/`TTL`/`PTTL`/`PERSIST`, lazy deletion |
| Persistence | AOF append log (`always`/`everysec`/`no` fsync), replay on startup, truncated-tail tolerance, `BGREWRITEAOF` compaction, `BGSAVE` snapshot |
| Pub/Sub | `SUBSCRIBE`/`PSUBSCRIBE` (pattern), `PUBLISH`, unsubscribe, `RESET` |
| Transactions | `MULTI`/`EXEC`/`DISCARD` + `WATCH` optimistic locking |
| Memory | `maxmemory` with `allkeys-lru` / `volatile-lru` / `noeviction` |
| Server | Single-threaded `selectors` event loop (like real Redis) |
| Extras | Python client library, benchmark tool, Docker image, CI |

Commands include `SET/GET/MSET/MGET/SETEX/APPEND/INCRBY`, `HSET/HGETALL/
HINCRBY`, `LPUSH/RPOP/LRANGE`, `SADD/SINTER/SUNION`, `ZADD/ZREVRANGE/ZRANK`,
`KEYS/SCAN/DBSIZE/INFO`, and more.

## How it works

```
clients ──TCP──▶ server.py ──▶ resp.py ──▶ store.py ──▶ aof.py
                 selectors      incremental  data types   append-only
                 event loop     RESP parser  + expiry     log + replay
                 pub/sub &                   + LRU
                 transactions                + WATCH versions
```

- **`server.py`** — one thread, one event loop, many connections. Commands
  execute atomically without locks, the same design decision as real Redis.
- **`resp.py`** — RESP encoder plus an incremental parser that tolerates
  partial TCP reads.
- **`store.py`** — the dataset: five types, expiration, LRU tracking,
  write recording for the AOF, and optimistic-lock versions.
- **`aof.py`** — durability: every write is appended in RESP format;
  expirations are normalized to absolute `PEXPIREAT` so TTLs survive
  restarts at the right moment. Rewrite/snapshot use temp-file + atomic
  rename so a crash cannot corrupt the old file.

## Performance

Measured locally with the bundled benchmark (10 clients, pipeline 10,
mixed SET/GET):

```
20,000 requests
throughput: 53,476 ops/sec
latency avg 0.175 ms | p50 0.154 ms | p99 1.018 ms
```

Reproduce with `make bench` against a running server. (Real Redis in C is
faster still; the point here is the architecture, and the benchmark script
works against either server for comparison.)

## Tests

```bash
make test
```

41 tests cover RESP, all data types, expiration, AOF round-trip and
truncated-tail recovery, LRU eviction, Pub/Sub, transactions with WATCH
abort, and end-to-end socket round trips. GitHub Actions runs them on
Python 3.10–3.12.

## Roadmap status

- [x] RESP protocol + TCP server + string commands + TTL
- [x] Hash / List / Set / Sorted Set data types
- [x] AOF persistence + snapshot + log rewrite
- [x] Pub/Sub
- [x] Transactions (`MULTI` / `EXEC` / `WATCH`)
- [x] Single-threaded event loop (`selectors`)
- [x] Benchmark tool + measured throughput
- [x] LRU eviction with `maxmemory`
- [x] Client library, examples, Docker deployment

## License

MIT
