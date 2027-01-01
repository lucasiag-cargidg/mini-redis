import time
import unittest

from mini_redis.resp import Error, SimpleString
from mini_redis.store import Store


class StoreTest(unittest.TestCase):
    def setUp(self):
        self.store = Store()

    def run_cmd(self, *parts: str):
        return self.store.execute([part.encode() for part in parts])

    def test_ping(self):
        self.assertEqual(self.run_cmd("PING"), SimpleString("PONG"))
        self.assertEqual(self.run_cmd("PING", "hi"), b"hi")

    def test_set_get(self):
        self.assertEqual(self.run_cmd("SET", "name", "neo"), SimpleString("OK"))
        self.assertEqual(self.run_cmd("GET", "name"), b"neo")
        self.assertIsNone(self.run_cmd("GET", "missing"))

    def test_set_nx_xx(self):
        self.assertEqual(self.run_cmd("SET", "k", "1", "NX"), SimpleString("OK"))
        self.assertIsNone(self.run_cmd("SET", "k", "2", "NX"))
        self.assertEqual(self.run_cmd("GET", "k"), b"1")
        self.assertIsNone(self.run_cmd("SET", "other", "2", "XX"))

    def test_del_exists(self):
        self.run_cmd("SET", "a", "1")
        self.run_cmd("SET", "b", "2")
        self.assertEqual(self.run_cmd("EXISTS", "a", "b", "c"), 2)
        self.assertEqual(self.run_cmd("DEL", "a", "c"), 1)
        self.assertIsNone(self.run_cmd("GET", "a"))

    def test_expiration(self):
        self.run_cmd("SET", "temp", "x", "PX", "30")
        self.assertEqual(self.run_cmd("GET", "temp"), b"x")
        time.sleep(0.05)
        self.assertIsNone(self.run_cmd("GET", "temp"))
        self.assertEqual(self.run_cmd("TTL", "temp"), -2)

    def test_ttl_no_expire(self):
        self.run_cmd("SET", "k", "v")
        self.assertEqual(self.run_cmd("TTL", "k"), -1)

    def test_incr_decr(self):
        self.assertEqual(self.run_cmd("INCR", "counter"), 1)
        self.assertEqual(self.run_cmd("INCR", "counter"), 2)
        self.assertEqual(self.run_cmd("DECR", "counter"), 1)

    def test_unknown_command(self):
        self.assertIsInstance(self.run_cmd("NOPE"), Error)

    def test_wrong_arity(self):
        self.assertIsInstance(self.run_cmd("GET"), Error)


if __name__ == "__main__":
    unittest.main()
