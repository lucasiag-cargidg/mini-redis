"""压测工具：测 SET/GET 吞吐与延迟（可对 mini-redis 或真 Redis 跑）。

    PYTHONPATH=src python3 tools/benchmark.py --port 6379 -n 50000 -c 20
"""
import argparse
import statistics
import threading
import time

from mini_redis.client import Client


def worker(port, total, results, pipeline):
    client = Client(port=port)
    latencies = []
    done = 0
    while done < total:
        batch = min(pipeline, total - done)
        start = time.perf_counter()
        client.pipeline(
            [("SET", f"key:{i}", "x" * 32) if i % 2 == 0 else ("GET", f"key:{i}")
             for i in range(done, done + batch)]
        )
        latencies.append((time.perf_counter() - start) / batch * 1000)
        done += batch
    results.extend(latencies)
    client.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=6379)
    parser.add_argument("-n", type=int, default=50000, help="total requests")
    parser.add_argument("-c", type=int, default=20, help="parallel clients")
    parser.add_argument("--pipeline", type=int, default=10)
    args = parser.parse_args()

    per_client = args.n // args.c
    results: list[float] = []
    threads = [
        threading.Thread(target=worker, args=(args.port, per_client, results, args.pipeline))
        for _ in range(args.c)
    ]
    start = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - start
    total = per_client * args.c
    results.sort()
    print(f"{total} requests, {args.c} clients, pipeline={args.pipeline}")
    print(f"throughput: {total / elapsed:,.0f} ops/sec")
    print(f"latency avg {statistics.mean(results):.3f} ms | "
          f"p50 {results[len(results)//2]:.3f} ms | "
          f"p99 {results[int(len(results)*0.99)]:.3f} ms")


if __name__ == "__main__":
    main()
