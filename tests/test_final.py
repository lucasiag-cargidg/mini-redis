import os
import socket
import tempfile
import time
import unittest

from mini_redis.aof import AOFWriter, load_aof
from mini_redis.client import Client
from mini_redis.resp import SimpleString
from mini_redis.server import MiniRedisServer
from mini_redis.store import Store


class PersistenceTest(unittest.TestCase):
    def test_aof_round_trip_all_types(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "appendonly.aof")
            store = Store()
            writer = AOFWriter(path, "always")
            store.on_write = writer.append
            for cmd in [
                [b"SET", b"name", b"neo"],
                [b"HSET", b"user:1", b"age", b"30"],
                [b"RPUSH", b"queue", b"a", b"b"],
                [b"SADD", b"tags", b"python"],
                [b"ZADD", b"board", b"100", b"alice"],
                [b"INCR", b"visits"],
                [b"INCR", b"visits"],
                [b"SET", b"code", b"123456", b"EX", b"3600"],
            ]:
                store.execute(cmd)
            writer.close()

            restored = Store()
            applied = load_aof(path, restored)
            self.assertGreaterEqual(applied, 8)
            self.assertEqual(restored.execute([b"GET", b"name"]), b"neo")
            self.assertEqual(restored.execute([b"HGET", b"user:1", b"age"]), b"30")
            self.assertEqual(restored.execute([b"LRANGE", b"queue", b"0", b"-1"]), [b"a", b"b"])
            self.assertEqual(restored.execute([b"GET", b"visits"]), b"2")
            ttl = restored.execute([b"TTL", b"code"])
            self.assertTrue(3500 < ttl <= 3600)

    def test_truncated_tail_is_tolerated(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "appendonly.aof")
            store = Store()
            writer = AOFWriter(path, "always")
            store.on_write = writer.append
            store.execute([b"SET", b"a", b"1"])
            writer.close()
            with open(path, "ab") as f:  # crash mid-write
                f.write(b"*3\r\n$3\r\nSET\r\n$1\r\nb")
            restored = Store()
            self.assertEqual(load_aof(path, restored), 1)
            self.assertEqual(restored.execute([b"GET", b"a"]), b"1")

    def test_bgrewriteaof_compacts(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "appendonly.aof")
            store = Store()
            writer = AOFWriter(path, "always")
            store.on_write = writer.append
            store.aof_writer = writer
            for i in range(50):
                store.execute([b"SET", b"counter", str(i).encode()])
            size_before = os.path.getsize(path)
            store.execute([b"BGREWRITEAOF"])
            self.assertLess(os.path.getsize(path), size_before)
            writer.close()
            restored = Store()
            load_aof(path, restored)
            self.assertEqual(restored.execute([b"GET", b"counter"]), b"49")


class SortedSetTest(unittest.TestCase):
    def test_leaderboard(self):
        store = Store()
        store.execute([b"ZADD", b"board", b"100", b"alice", b"200", b"bob"])
        store.execute([b"ZINCRBY", b"board", b"150", b"alice"])
        self.assertEqual(
            store.execute([b"ZREVRANGE", b"board", b"0", b"-1", b"WITHSCORES"]),
            [b"alice", b"250", b"bob", b"200"],
        )
        self.assertEqual(store.execute([b"TYPE", b"board"]), SimpleString("zset"))
        self.assertEqual(store.execute([b"ZRANK", b"board", b"bob"]), 0)


class LruTest(unittest.TestCase):
    def test_allkeys_lru_evicts_oldest(self):
        store = Store(maxmemory=400, maxmemory_policy="allkeys-lru")
        for i in range(20):
            store.execute([b"SET", f"key:{i}".encode(), b"x" * 20])
        self.assertLess(store.execute([b"DBSIZE"]), 20)
        self.assertGreater(store.evicted_keys, 0)
        # Most recent keys survive.
        self.assertEqual(store.execute([b"GET", b"key:19"]), b"x" * 20)


class ServerFeaturesTest(unittest.TestCase):
    """Pub/Sub and transactions over real sockets."""

    def setUp(self):
        self.server = MiniRedisServer(("127.0.0.1", 0))
        self.port = self.server.address[1]
        self.server.start_in_thread()

    def tearDown(self):
        self.server.shutdown()

    def test_pubsub(self):
        from mini_redis.resp import decode

        sub = Client(port=self.port)
        self.assertEqual(sub.execute("SUBSCRIBE", "news")[0], b"subscribe")
        pub = Client(port=self.port)
        self.assertEqual(pub.publish("news", "hello"), 1)
        message = decode(sub._file)
        self.assertEqual(message, [b"message", b"news", b"hello"])
        sub.close(); pub.close()

    def test_transaction_exec_and_watch_abort(self):
        client = Client(port=self.port)
        client.set("balance", 100)
        self.assertEqual(client.execute("MULTI"), SimpleString("OK"))
        self.assertEqual(client.execute("INCRBY", "balance", -30), SimpleString("QUEUED"))
        self.assertEqual(client.execute("INCRBY", "balance", -20), SimpleString("QUEUED"))
        self.assertEqual(client.execute("EXEC"), [70, 50])

        # WATCH: another client changes the key -> EXEC aborts (null array).
        other = Client(port=self.port)
        client.execute("WATCH", "balance")
        other.set("balance", 999)
        client.execute("MULTI")
        client.execute("SET", "balance", 0)
        with socket.create_connection(("127.0.0.1", self.port), timeout=5) as raw:
            pass  # EXEC reply checked via client below
        self.assertIsNone(client.execute("EXEC"))
        self.assertEqual(client.get("balance"), b"999")
        client.close(); other.close()


if __name__ == "__main__":
    unittest.main()
