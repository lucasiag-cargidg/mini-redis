import io
import unittest

from mini_redis.resp import Error, SimpleString, decode, encode


class EncodeTest(unittest.TestCase):
    def test_simple_string(self):
        self.assertEqual(encode(SimpleString("OK")), b"+OK\r\n")

    def test_error(self):
        self.assertEqual(encode(Error("ERR bad")), b"-ERR bad\r\n")

    def test_integer(self):
        self.assertEqual(encode(42), b":42\r\n")

    def test_bulk_string(self):
        self.assertEqual(encode(b"hello"), b"$5\r\nhello\r\n")

    def test_null(self):
        self.assertEqual(encode(None), b"$-1\r\n")

    def test_array(self):
        self.assertEqual(
            encode([b"SET", b"name", b"neo"]),
            b"*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$3\r\nneo\r\n",
        )


class DecodeTest(unittest.TestCase):
    def test_command_array(self):
        stream = io.BytesIO(b"*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$3\r\nneo\r\n")
        self.assertEqual(decode(stream), [b"SET", b"name", b"neo"])

    def test_inline_command(self):
        self.assertEqual(decode(io.BytesIO(b"PING\r\n")), [b"PING"])

    def test_binary_safe_bulk_string(self):
        payload = b"a\r\nb\x00c"
        stream = io.BytesIO(b"$6\r\n" + payload + b"\r\n")
        self.assertEqual(decode(stream), payload)

    def test_eof(self):
        with self.assertRaises(EOFError):
            decode(io.BytesIO(b""))


if __name__ == "__main__":
    unittest.main()
