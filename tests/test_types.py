import unittest

from mini_redis.resp import Error, SimpleString
from mini_redis.store import Store


class HashTest(unittest.TestCase):
    def setUp(self):
        self.store = Store()

    def run_cmd(self, *parts: str):
        return self.store.execute([part.encode() for part in parts])

    def test_hset_hget(self):
        self.assertEqual(self.run_cmd("HSET", "user:1", "name", "neo", "age", "30"), 2)
        self.assertEqual(self.run_cmd("HGET", "user:1", "name"), b"neo")
        self.assertEqual(self.run_cmd("HSET", "user:1", "name", "trinity"), 0)
        self.assertEqual(self.run_cmd("HGET", "user:1", "name"), b"trinity")
        self.assertIsNone(self.run_cmd("HGET", "user:1", "city"))
        self.assertIsNone(self.run_cmd("HGET", "missing", "name"))

    def test_hgetall_hmget(self):
        self.run_cmd("HSET", "user:1", "name", "neo", "age", "30")
        self.assertEqual(
            self.run_cmd("HGETALL", "user:1"),
            [b"name", b"neo", b"age", b"30"],
        )
        self.assertEqual(
            self.run_cmd("HMGET", "user:1", "name", "city"),
            [b"neo", None],
        )
        self.assertEqual(self.run_cmd("HGETALL", "missing"), [])

    def test_hdel_drops_empty_hash(self):
        self.run_cmd("HSET", "user:1", "name", "neo")
        self.assertEqual(self.run_cmd("HDEL", "user:1", "name", "age"), 1)
        # An empty hash must not exist anymore.
        self.assertEqual(self.run_cmd("EXISTS", "user:1"), 0)
        self.assertEqual(self.run_cmd("TYPE", "user:1"), SimpleString("none"))

    def test_hincrby(self):
        self.assertEqual(self.run_cmd("HINCRBY", "stats", "visits", "5"), 5)
        self.assertEqual(self.run_cmd("HINCRBY", "stats", "visits", "-2"), 3)

    def test_hash_metadata(self):
        self.run_cmd("HSET", "user:1", "name", "neo", "age", "30")
        self.assertEqual(self.run_cmd("HLEN", "user:1"), 2)
        self.assertEqual(self.run_cmd("HEXISTS", "user:1", "name"), 1)
        self.assertEqual(self.run_cmd("HEXISTS", "user:1", "city"), 0)
        self.assertEqual(sorted(self.run_cmd("HKEYS", "user:1")), [b"age", b"name"])
        self.assertEqual(self.run_cmd("TYPE", "user:1"), SimpleString("hash"))


class ListTest(unittest.TestCase):
    def setUp(self):
        self.store = Store()

    def run_cmd(self, *parts: str):
        return self.store.execute([part.encode() for part in parts])

    def test_push_pop(self):
        self.assertEqual(self.run_cmd("RPUSH", "queue", "a", "b", "c"), 3)
        self.assertEqual(self.run_cmd("LPUSH", "queue", "z"), 4)
        self.assertEqual(self.run_cmd("LPOP", "queue"), b"z")
        self.assertEqual(self.run_cmd("RPOP", "queue"), b"c")
        self.assertEqual(self.run_cmd("LLEN", "queue"), 2)

    def test_lrange(self):
        self.run_cmd("RPUSH", "queue", "a", "b", "c", "d")
        self.assertEqual(self.run_cmd("LRANGE", "queue", "0", "-1"),
                         [b"a", b"b", b"c", b"d"])
        self.assertEqual(self.run_cmd("LRANGE", "queue", "1", "2"), [b"b", b"c"])
        self.assertEqual(self.run_cmd("LRANGE", "queue", "-2", "-1"), [b"c", b"d"])
        self.assertEqual(self.run_cmd("LRANGE", "queue", "5", "10"), [])
        self.assertEqual(self.run_cmd("LRANGE", "missing", "0", "-1"), [])

    def test_lindex_and_count_pop(self):
        self.run_cmd("RPUSH", "queue", "a", "b", "c")
        self.assertEqual(self.run_cmd("LINDEX", "queue", "-1"), b"c")
        self.assertIsNone(self.run_cmd("LINDEX", "queue", "9"))
        self.assertEqual(self.run_cmd("LPOP", "queue", "2"), [b"a", b"b"])
        self.assertEqual(self.run_cmd("LPOP", "queue", "5"), [b"c"])
        self.assertEqual(self.run_cmd("EXISTS", "queue"), 0)
        self.assertIsNone(self.run_cmd("LPOP", "queue"))


class SetTest(unittest.TestCase):
    def setUp(self):
        self.store = Store()

    def run_cmd(self, *parts: str):
        return self.store.execute([part.encode() for part in parts])

    def test_sadd_dedupes(self):
        self.assertEqual(self.run_cmd("SADD", "tags", "python", "redis", "python"), 2)
        self.assertEqual(self.run_cmd("SCARD", "tags"), 2)
        self.assertEqual(self.run_cmd("SISMEMBER", "tags", "redis"), 1)
        self.assertEqual(self.run_cmd("SISMEMBER", "tags", "go"), 0)
        self.assertEqual(sorted(self.run_cmd("SMEMBERS", "tags")),
                         [b"python", b"redis"])

    def test_srem_drops_empty_set(self):
        self.run_cmd("SADD", "tags", "python")
        self.assertEqual(self.run_cmd("SREM", "tags", "python", "go"), 1)
        self.assertEqual(self.run_cmd("EXISTS", "tags"), 0)

    def test_sinter_sunion(self):
        self.run_cmd("SADD", "a", "1", "2", "3")
        self.run_cmd("SADD", "b", "2", "3", "4")
        self.assertEqual(sorted(self.run_cmd("SINTER", "a", "b")), [b"2", b"3"])
        self.assertEqual(sorted(self.run_cmd("SUNION", "a", "b")),
                         [b"1", b"2", b"3", b"4"])
        self.assertEqual(self.run_cmd("SINTER", "a", "missing"), [])


class WrongTypeTest(unittest.TestCase):
    def setUp(self):
        self.store = Store()

    def run_cmd(self, *parts: str):
        return self.store.execute([part.encode() for part in parts])

    def test_wrongtype_errors(self):
        self.run_cmd("HSET", "user:1", "name", "neo")
        for command in [
            ("GET", "user:1"),
            ("INCR", "user:1"),
            ("LPUSH", "user:1", "x"),
            ("SADD", "user:1", "x"),
        ]:
            result = self.run_cmd(*command)
            self.assertIsInstance(result, Error, command)
            self.assertIn("WRONGTYPE", str(result))

    def test_set_overwrites_any_type(self):
        self.run_cmd("RPUSH", "queue", "a")
        self.assertEqual(self.run_cmd("SET", "queue", "plain"), SimpleString("OK"))
        self.assertEqual(self.run_cmd("TYPE", "queue"), SimpleString("string"))
        self.assertEqual(self.run_cmd("GET", "queue"), b"plain")

    def test_expire_applies_to_collections(self):
        self.run_cmd("SADD", "tags", "python")
        self.assertEqual(self.run_cmd("EXPIRE", "tags", "100"), 1)
        ttl = self.run_cmd("TTL", "tags")
        self.assertTrue(0 < ttl <= 100)


if __name__ == "__main__":
    unittest.main()
