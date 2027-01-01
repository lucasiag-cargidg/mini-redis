"""RESP (REdis Serialization Protocol) encoding and decoding.

Redis clients and servers talk to each other using RESP, a simple
text-based protocol. Every value starts with a one-byte type marker:

    +OK\r\n          simple string
    -ERR message\r\n error
    :42\r\n          integer
    $5\r\nhello\r\n  bulk string (length-prefixed, binary safe)
    $-1\r\n          null bulk string
    *2\r\n...        array of values

Commands are sent as arrays of bulk strings, e.g. ``SET name neo`` is:

    *3\r\n$3\r\nSET\r\n$4\r\nname\r\n$3\r\nneo\r\n
"""

from __future__ import annotations


class RespError(Exception):
    """Raised when a client sends bytes that are not valid RESP."""


class SimpleString(str):
    """A RESP simple string, encoded with the ``+`` marker."""


class Error(str):
    """A RESP error, encoded with the ``-`` marker."""


def encode(value: object) -> bytes:
    """Encode a Python value as RESP bytes."""
    if value is None:
        return b"$-1\r\n"
    if isinstance(value, Error):
        return f"-{value}\r\n".encode()
    if isinstance(value, SimpleString):
        return f"+{value}\r\n".encode()
    if isinstance(value, bool):  # bool is a subclass of int; check it first
        return f":{int(value)}\r\n".encode()
    if isinstance(value, int):
        return f":{value}\r\n".encode()
    if isinstance(value, (bytes, bytearray)):
        data = bytes(value)
        return b"$" + str(len(data)).encode() + b"\r\n" + data + b"\r\n"
    if isinstance(value, str):
        return encode(value.encode())
    if isinstance(value, (list, tuple)):
        parts = [f"*{len(value)}\r\n".encode()]
        parts.extend(encode(item) for item in value)
        return b"".join(parts)
    raise TypeError(f"cannot RESP-encode {type(value).__name__}")


def _readline(stream) -> bytes:
    line = stream.readline()
    if not line:
        raise EOFError
    if not line.endswith(b"\r\n"):
        raise RespError("expected CRLF line ending")
    return line[:-2]


def _read_exactly(stream, count: int) -> bytes:
    data = stream.read(count)
    if len(data) < count:
        raise EOFError
    return data


def decode(stream) -> object:
    """Decode one RESP value from a buffered binary stream.

    Raises EOFError when the client disconnects cleanly between commands.
    Also accepts *inline commands* (``PING\r\n``) so humans can talk to the
    server with telnet/netcat, just like real Redis allows.
    """
    first = stream.read(1)
    if not first:
        raise EOFError

    if first == b"+":
        return SimpleString(_readline(stream).decode())
    if first == b"-":
        return Error(_readline(stream).decode())
    if first == b":":
        return int(_readline(stream))
    if first == b"$":
        length = int(_readline(stream))
        if length == -1:
            return None
        data = _read_exactly(stream, length)
        if _read_exactly(stream, 2) != b"\r\n":
            raise RespError("bulk string not terminated by CRLF")
        return data
    if first == b"*":
        count = int(_readline(stream))
        if count == -1:
            return None
        return [decode(stream) for _ in range(count)]

    # Inline command: the first byte is part of the command itself.
    rest = stream.readline()
    if not rest.endswith(b"\r\n") and not rest.endswith(b"\n"):
        raise RespError("inline command not terminated by newline")
    line = (first + rest).strip()
    if not line:
        return []
    return line.split()


def try_parse_command(buffer: bytes) -> tuple[list[bytes] | None, int]:
    """Parse one command from the front of ``buffer`` without blocking.

    Returns ``(command, bytes_consumed)``, or ``(None, 0)`` when the buffer
    does not yet hold a complete command. This is what the single-threaded
    event loop uses: partial TCP reads simply wait for more bytes.
    Raises RespError on malformed input.
    """
    if not buffer:
        return None, 0
    if buffer[:1] != b"*":
        # Inline command, terminated by a newline.
        end = buffer.find(b"\n")
        if end == -1:
            return None, 0
        line = buffer[:end].strip()
        return (line.split() if line else []), end + 1

    pos = 0

    def read_line() -> bytes | None:
        nonlocal pos
        end = buffer.find(b"\r\n", pos)
        if end == -1:
            return None
        line = buffer[pos:end]
        pos = end + 2
        return line

    header = read_line()
    if header is None:
        return None, 0
    try:
        count = int(header[1:])
    except ValueError:
        raise RespError("invalid multibulk length")
    if count <= 0:
        return [], pos
    parts: list[bytes] = []
    for _ in range(count):
        if pos >= len(buffer):
            return None, 0
        if buffer[pos : pos + 1] != b"$":
            raise RespError("expected bulk string in command array")
        length_line = read_line()
        if length_line is None:
            return None, 0
        try:
            length = int(length_line[1:])
        except ValueError:
            raise RespError("invalid bulk length")
        if length == -1:
            parts.append(b"")
            continue
        if len(buffer) < pos + length + 2:
            return None, 0
        parts.append(buffer[pos : pos + length])
        if buffer[pos + length : pos + length + 2] != b"\r\n":
            raise RespError("bulk string not terminated by CRLF")
        pos += length + 2
    return parts, pos
