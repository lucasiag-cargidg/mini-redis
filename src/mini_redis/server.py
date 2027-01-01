"""Single-threaded event-loop TCP server, like real Redis.

One thread, one ``selectors`` loop, many connections. Because commands run
one at a time on the loop thread, every command is atomic without locks —
that is the core design decision that makes Redis fast and simple. The
store still carries a lock so it can be embedded/tested from other threads.

Per-connection state handled here (not in the store):
- Pub/Sub subscriptions (SUBSCRIBE / PSUBSCRIBE / UNSUBSCRIBE ...)
- Transactions (MULTI queues commands, EXEC runs them atomically,
  WATCH gives optimistic locking)
"""

from __future__ import annotations

import selectors
import socket
import threading

from .resp import Error, RespError, SimpleString, encode, try_parse_command
from .store import Store

_SUBSCRIBE_COMMANDS = {"SUBSCRIBE", "PSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "PING", "RESET"}


class Connection:
    """One client connection: buffers, subscriptions, transaction state."""

    def __init__(self, sock: socket.socket, store: Store) -> None:
        self.sock = sock
        self.store = store
        self.in_buffer = b""
        self.out_buffer = b""
        self.channels: set[bytes] = set()
        self.patterns: set[bytes] = set()
        self.in_multi = False
        self.queued: list[list[bytes]] = []
        self.watched: dict[bytes, int] = {}
        self.closed = False

    # Called by Store.publish, possibly from another connection's command.
    def deliver(self, message: list) -> None:
        self.out_buffer += encode(message)

    def subscription_count(self) -> int:
        return len(self.channels) + len(self.patterns)

    def handle_command(self, command: list[bytes]) -> None:
        if not command:
            return
        name = command[0].decode(errors="replace").upper()
        args = command[1:]

        if self.subscription_count() and name not in _SUBSCRIBE_COMMANDS:
            self._reply(Error(
                f"ERR Can't execute '{name.lower()}': only (P)SUBSCRIBE / "
                "(P)UNSUBSCRIBE / PING / RESET are allowed in this context"
            ))
            return

        if name == "SUBSCRIBE":
            for channel in args:
                self.channels.add(channel)
                self.store.add_subscriber(self)
                self._reply([b"subscribe", channel, self.subscription_count()])
            return
        if name == "PSUBSCRIBE":
            for pattern in args:
                self.patterns.add(pattern)
                self.store.add_subscriber(self)
                self._reply([b"psubscribe", pattern, self.subscription_count()])
            return
        if name in ("UNSUBSCRIBE", "PUNSUBSCRIBE"):
            targets = args or list(
                self.channels if name == "UNSUBSCRIBE" else self.patterns
            )
            for target in targets:
                (self.channels if name == "UNSUBSCRIBE" else self.patterns).discard(target)
                self._reply([
                    name.lower().encode(), target, self.subscription_count(),
                ])
            if not targets:
                self._reply([name.lower().encode(), None, self.subscription_count()])
            return
        if name == "RESET":
            self.channels.clear()
            self.patterns.clear()
            self.in_multi = False
            self.queued.clear()
            self.watched.clear()
            self._reply(SimpleString("RESET"))
            return

        # Transactions -----------------------------------------------------
        if name == "MULTI":
            if self.in_multi:
                self._reply(Error("ERR MULTI calls can not be nested"))
            else:
                self.in_multi = True
                self.queued = []
                self._reply(SimpleString("OK"))
            return
        if name == "EXEC":
            if not self.in_multi:
                self._reply(Error("ERR EXEC without MULTI"))
                return
            queued, watched = self.queued, self.watched
            self.in_multi, self.queued, self.watched = False, [], {}
            results = self.store.execute_many(queued, watched or None)
            # RESP null array when a WATCHed key changed.
            self.out_buffer += b"*-1\r\n" if results is None else encode(results)
            return
        if name == "DISCARD":
            if not self.in_multi:
                self._reply(Error("ERR DISCARD without MULTI"))
                return
            self.in_multi, self.queued, self.watched = False, [], {}
            self._reply(SimpleString("OK"))
            return
        if name == "WATCH":
            if self.in_multi:
                self._reply(Error("ERR WATCH inside MULTI is not allowed"))
                return
            for key in args:
                self.watched[key] = self.store.key_version(key)
            self._reply(SimpleString("OK"))
            return
        if name == "UNWATCH":
            self.watched.clear()
            self._reply(SimpleString("OK"))
            return

        if self.in_multi:
            self.queued.append(command)
            self._reply(SimpleString("QUEUED"))
            return

        self._reply(self.store.execute(command))

    def _reply(self, value: object) -> None:
        self.out_buffer += encode(value)


class MiniRedisServer:
    """Event-loop server. ``serve_forever`` blocks; ``shutdown`` stops it."""

    def __init__(self, address: tuple[str, int], store: Store | None = None) -> None:
        self.store = store or Store()
        self._selector = selectors.DefaultSelector()
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(address)
        self._listener.listen(128)
        self._listener.setblocking(False)
        self._selector.register(self._listener, selectors.EVENT_READ, None)
        self._running = False
        self._thread: threading.Thread | None = None

    @property
    def address(self) -> tuple[str, int]:
        return self._listener.getsockname()

    server_address = address  # socketserver-compatible alias

    def server_close(self) -> None:
        pass  # shutdown() already released everything

    def serve_forever(self) -> None:
        self._running = True
        while self._running:
            for key, mask in self._selector.select(timeout=0.1):
                if key.data is None:
                    self._accept()
                else:
                    conn: Connection = key.data
                    if mask & selectors.EVENT_READ:
                        self._read(conn)
                    if not conn.closed and mask & selectors.EVENT_WRITE:
                        self._flush(conn)

    def start_in_thread(self) -> threading.Thread:
        self._thread = threading.Thread(target=self.serve_forever, daemon=True)
        self._thread.start()
        return self._thread

    def shutdown(self) -> None:
        self._running = False
        if self._thread is not None:
            self._thread.join(timeout=2)
        for key in list(self._selector.get_map().values()):
            if key.data is not None:
                self._close(key.data)
        self._selector.unregister(self._listener)
        self._listener.close()
        self._selector.close()

    # -- internals ----------------------------------------------------------

    def _accept(self) -> None:
        try:
            sock, _ = self._listener.accept()
        except BlockingIOError:
            return
        sock.setblocking(False)
        conn = Connection(sock, self.store)
        self._selector.register(sock, selectors.EVENT_READ, conn)

    def _read(self, conn: Connection) -> None:
        try:
            data = conn.sock.recv(65536)
        except (BlockingIOError, ConnectionResetError):
            data = b""
        if not data:
            self._close(conn)
            return
        conn.in_buffer += data
        while True:
            try:
                command, consumed = try_parse_command(conn.in_buffer)
            except RespError as exc:
                conn.out_buffer += encode(Error(f"ERR Protocol error: {exc}"))
                conn.in_buffer = b""
                break
            if command is None:
                break
            conn.in_buffer = conn.in_buffer[consumed:]
            conn.handle_command(command)
        self._update_events(conn)
        if conn.out_buffer:
            self._flush(conn)
        # A command may have produced output for other connections
        # (PUBLISH delivering to subscribers): flush those too.
        for key in list(self._selector.get_map().values()):
            other = key.data
            if other is not None and other is not conn and not other.closed:
                if other.out_buffer:
                    self._flush(other)

    def _flush(self, conn: Connection) -> None:
        if not conn.out_buffer:
            self._update_events(conn)
            return
        try:
            sent = conn.sock.send(conn.out_buffer)
        except (BlockingIOError, ConnectionResetError):
            sent = 0
        conn.out_buffer = conn.out_buffer[sent:]
        self._update_events(conn)

    def _update_events(self, conn: Connection) -> None:
        if conn.closed:
            return
        events = selectors.EVENT_READ
        if conn.out_buffer:
            events |= selectors.EVENT_WRITE
        try:
            self._selector.modify(conn.sock, events, conn)
        except (KeyError, ValueError):
            pass

    def _close(self, conn: Connection) -> None:
        if conn.closed:
            return
        conn.closed = True
        self.store.remove_subscriber(conn)
        try:
            self._selector.unregister(conn.sock)
        except (KeyError, ValueError):
            pass
        conn.sock.close()


def serve(host: str = "127.0.0.1", port: int = 6379, store: Store | None = None) -> None:
    server = MiniRedisServer((host, port), store)
    print(f"mini-redis listening on {host}:{port} (Ctrl+C to stop)", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nbye")
    finally:
        server.shutdown()
