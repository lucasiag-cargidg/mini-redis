import socket
import threading
import unittest

from mini_redis.server import MiniRedisServer


class ServerTest(unittest.TestCase):
    """End-to-end: talk to the server over a real TCP socket, like redis-cli."""

    def setUp(self):
        self.server = MiniRedisServer(("127.0.0.1", 0))  # port 0 = pick a free one
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def test_round_trip(self):
        with socket.create_connection(("127.0.0.1", self.port), timeout=5) as sock:
            file = sock.makefile("rb")

            sock.sendall(b"*1\r\n$4\r\nPING\r\n")
            self.assertEqual(file.readline(), b"+PONG\r\n")

            sock.sendall(b"*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$3\r\nneo\r\n")
            self.assertEqual(file.readline(), b"+OK\r\n")

            sock.sendall(b"*2\r\n$3\r\nGET\r\n$4\r\nname\r\n")
            self.assertEqual(file.readline(), b"$3\r\n")
            self.assertEqual(file.readline(), b"neo\r\n")

            # Inline commands work too (telnet-style).
            sock.sendall(b"PING\r\n")
            self.assertEqual(file.readline(), b"+PONG\r\n")


if __name__ == "__main__":
    unittest.main()
