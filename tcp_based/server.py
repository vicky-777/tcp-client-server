"""
TCP Chat Server
---------------
Multi-threaded server using Python's socket + threading libraries.
- 1 thread per connected client
- threading.Lock protects the shared client registry
- Broadcasts messages to all peers except the sender
- Handles abrupt disconnects and race conditions gracefully
"""

import socket
import threading
import sys
import logging
from datetime import datetime

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  [SERVER] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

HOST = "127.0.0.1"
PORT = 9090
MAX_CLIENTS = 50
BUFFER = 4096
# Length-prefix framing: first 4 bytes = message length (big-endian uint32)
HEADER = 4


# ── Helpers ────────────────────────────────────────────────────────────────

def encode(text: str) -> bytes:
    """Frame a string as  [4-byte length][utf-8 payload]."""
    payload = text.encode("utf-8")
    return len(payload).to_bytes(HEADER, "big") + payload


def recv_message(sock: socket.socket) -> str | None:
    """Read one framed message from a socket. Returns None on disconnect."""
    try:
        raw_len = _recv_exact(sock, HEADER)
        if not raw_len:
            return None
        msg_len = int.from_bytes(raw_len, "big")
        raw_msg = _recv_exact(sock, msg_len)
        if not raw_msg:
            return None
        return raw_msg.decode("utf-8")
    except (OSError, ConnectionResetError):
        return None


def _recv_exact(sock: socket.socket, n: int) -> bytes | None:
    """Read exactly n bytes, looping until done or connection drops."""
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            return None
        buf += chunk
    return buf


# ── Server ─────────────────────────────────────────────────────────────────

class ChatServer:
    def __init__(self, host: str = HOST, port: int = PORT):
        self.host = host
        self.port = port
        # Registry: socket → nickname
        self._clients: dict[socket.socket, str] = {}
        self._lock = threading.Lock()

    # ── Registry helpers ──

    def _register(self, sock: socket.socket, nickname: str) -> None:
        with self._lock:
            self._clients[sock] = nickname

    def _deregister(self, sock: socket.socket) -> str | None:
        with self._lock:
            return self._clients.pop(sock, None)

    def _client_count(self) -> int:
        with self._lock:
            return len(self._clients)

    # ── Broadcast ──

    def _broadcast(self, message: str, exclude: socket.socket | None = None) -> None:
        """Send a framed message to every registered client except `exclude`."""
        data = encode(message)
        dead: list[socket.socket] = []

        with self._lock:
            targets = list(self._clients.keys())

        for sock in targets:
            if sock is exclude:
                continue
            try:
                sock.sendall(data)
            except OSError:
                dead.append(sock)

        for sock in dead:
            self._handle_disconnect(sock)

    def _send_to(self, sock: socket.socket, message: str) -> None:
        """Send a framed message to a single client."""
        try:
            sock.sendall(encode(message))
        except OSError:
            self._handle_disconnect(sock)

    # ── Disconnect ──

    def _handle_disconnect(self, sock: socket.socket) -> None:
        nickname = self._deregister(sock)
        if nickname is None:
            return          # already removed by another thread
        try:
            sock.close()
        except OSError:
            pass
        log.info("'%s' disconnected. Active clients: %d", nickname, self._client_count())
        self._broadcast(f"[{self._timestamp()}] *** {nickname} has left the chat ***")

    # ── Per-client thread ──

    def _handle_client(self, sock: socket.socket, addr: tuple) -> None:
        log.info("New connection from %s:%d", *addr)

        # Negotiate a nickname
        self._send_to(sock, "Welcome! Enter your nickname: ")
        nickname = recv_message(sock)
        if not nickname:
            sock.close()
            return
        nickname = nickname.strip()[:32] or f"user_{addr[1]}"

        self._register(sock, nickname)
        log.info("'%s' joined. Active clients: %d", nickname, self._client_count())

        self._broadcast(
            f"[{self._timestamp()}] *** {nickname} has joined the chat ({self._client_count()} online) ***",
            exclude=sock,
        )
        self._send_to(sock, f"[{self._timestamp()}] You joined as '{nickname}'. Type /quit to leave.")

        # Main receive loop
        while True:
            text = recv_message(sock)
            if text is None:
                break
            text = text.strip()
            if not text:
                continue
            if text.lower() in ("/quit", "/exit"):
                self._send_to(sock, "Goodbye!")
                break
            log.info("[%s]: %s", nickname, text)
            self._broadcast(f"[{self._timestamp()}] {nickname}: {text}", exclude=sock)

        self._handle_disconnect(sock)

    # ── Main loop ──

    def start(self) -> None:
        server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_sock.bind((self.host, self.port))
        server_sock.listen(MAX_CLIENTS)
        log.info("Listening on %s:%d (max %d clients)", self.host, self.port, MAX_CLIENTS)

        try:
            while True:
                try:
                    client_sock, addr = server_sock.accept()
                except OSError:
                    break
                t = threading.Thread(
                    target=self._handle_client,
                    args=(client_sock, addr),
                    daemon=True,
                )
                t.start()
        except KeyboardInterrupt:
            log.info("Shutting down…")
        finally:
            server_sock.close()

    @staticmethod
    def _timestamp() -> str:
        return datetime.now().strftime("%H:%M:%S")


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else PORT
    ChatServer(HOST, port).start()
