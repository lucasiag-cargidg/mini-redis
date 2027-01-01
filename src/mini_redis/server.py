"""TCP server: accept connections, decode RESP, execute, reply.

One thread per connection keeps the code easy to follow. Real Redis uses a
single-threaded event loop instead — replacing this threading model with an
event loop is a planned milestone (see docs/ROADMAP.md).
"""

from __future__ import annotations

import socketserver

from .resp import Error, RespError, decode, encode
from .store import Store


class _Handler(socketserver.StreamRequestHandler):
    store: Store  # set by MiniRedisServer

    def handle(self) -> None:
        while True:
            try:
                command = decode(self.rfile)
            except EOFError:
                return  # client went away
            except (RespError, ValueError) as exc:
                self.wfile.write(encode(Error(f"ERR Protocol error: {exc}")))
                return
            if not isinstance(command, list) or not all(
                isinstance(part, bytes) for part in command
            ):
                self.wfile.write(encode(Error("ERR Protocol error: expected array of bulk strings")))
                return
            reply = self.store.execute(command)
            self.wfile.write(encode(reply))


class MiniRedisServer(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address: tuple[str, int], store: Store | None = None) -> None:
        self.store = store or Store()
        handler = type("BoundHandler", (_Handler,), {"store": self.store})
        super().__init__(address, handler)


def serve(host: str = "127.0.0.1", port: int = 6379) -> None:
    with MiniRedisServer((host, port)) as server:
        print(f"mini-redis listening on {host}:{port} (Ctrl+C to stop)")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            print("\nbye")
