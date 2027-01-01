"""Command-line entry point.

Examples:
    python3 -m mini_redis                              # plain, in-memory
    python3 -m mini_redis --appendonly yes             # AOF persistence
    python3 -m mini_redis --maxmemory 100mb           # LRU cache mode
"""

import argparse
import os

from .aof import AOFWriter, load_aof
from .server import serve
from .store import Store


def parse_memory(value: str) -> int:
    value = value.strip().lower()
    units = {"kb": 1024, "mb": 1024**2, "gb": 1024**3, "k": 1024, "m": 1024**2, "g": 1024**3}
    for suffix, factor in sorted(units.items(), key=lambda kv: -len(kv[0])):
        if value.endswith(suffix):
            return int(float(value[: -len(suffix)]) * factor)
    return int(value)


def main() -> None:
    parser = argparse.ArgumentParser(prog="mini-redis", description="A tiny Redis clone")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6379)
    parser.add_argument("--appendonly", choices=["yes", "no"], default="no")
    parser.add_argument("--appendfilename", default="appendonly.aof")
    parser.add_argument(
        "--appendfsync", choices=["always", "everysec", "no"], default="everysec"
    )
    parser.add_argument("--snapshot", default="dump.snapshot",
                        help="snapshot file loaded at startup / written by BGSAVE")
    parser.add_argument("--maxmemory", default="0",
                        help="e.g. 100mb; 0 = unlimited")
    parser.add_argument(
        "--maxmemory-policy",
        choices=["allkeys-lru", "volatile-lru", "noeviction"],
        default="allkeys-lru",
    )
    args = parser.parse_args()

    store = Store(
        maxmemory=parse_memory(args.maxmemory),
        maxmemory_policy=args.maxmemory_policy,
    )
    store.snapshot_path = args.snapshot

    replayed = load_aof(args.snapshot, store)
    if replayed:
        print(f"loaded snapshot {args.snapshot}: {replayed} commands", flush=True)

    if args.appendonly == "yes":
        replayed = load_aof(args.appendfilename, store)
        if replayed:
            print(f"replayed AOF {args.appendfilename}: {replayed} commands", flush=True)
        writer = AOFWriter(args.appendfilename, args.appendfsync)
        store.aof_writer = writer
        store.on_write = writer.append
        print(f"AOF enabled: {args.appendfilename} (fsync={args.appendfsync})", flush=True)

    if store.maxmemory:
        print(f"maxmemory={store.maxmemory} policy={store.maxmemory_policy}", flush=True)

    try:
        serve(args.host, args.port, store)
    finally:
        if store.aof_writer is not None:
            store.aof_writer.close()


if __name__ == "__main__":
    main()
