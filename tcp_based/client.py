"""
TCP Chat Client
---------------
Connects to the chat server and runs two threads:
  - receive_thread: continuously reads incoming messages and prints them
  - main thread:    reads stdin and sends messages to the server

Uses the same 4-byte length-prefix framing as the server.
"""

import socket
import threading
import sys
import logging

logging.basicConfig(
    level=logging.WARNING,       # quiet by default; -v flag enables INFO
    format="%(asctime)s  [CLIENT] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

HOST = "127.0.0.1"
PORT = 9090
BUFFER = 4096
HEADER = 4


# ── Framing helpers (identical to server) ──────────────────────────────────

def encode(text: str) -> bytes:
    payload = text.encode("utf-8")
    return len(payload).to_bytes(HEADER, "big") + payload


def recv_message(sock: socket.socket) -> str | None:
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
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            return None
        buf += chunk
    return buf


# ── Client ─────────────────────────────────────────────────────────────────

class ChatClient:
    def __init__(self, host: str = HOST, port: int = PORT):
        self.host = host
        self.port = port
        self._sock: socket.socket | None = None
        self._running = False
        self._stop_event = threading.Event()

    def connect(self) -> bool:
        try:
            self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self._sock.connect((self.host, self.port))
            self._running = True
            log.info("Connected to %s:%d", self.host, self.port)
            return True
        except ConnectionRefusedError:
            print(f"[error] Could not connect to {self.host}:{self.port} — is the server running?")
            return False

    def _receive_loop(self) -> None:
        """Runs in a daemon thread. Prints incoming messages to stdout."""
        while self._running and not self._stop_event.is_set():
            msg = recv_message(self._sock)
            if msg is None:
                if self._running:
                    print("\n[disconnected] Server closed the connection.")
                    self._stop_event.set()
                break
            # Move cursor to start of line, print message, reprint prompt
            print(f"\r{msg}\n> ", end="", flush=True)

    def _send(self, text: str) -> bool:
        try:
            self._sock.sendall(encode(text))
            return True
        except OSError:
            return False

    def run(self) -> None:
        if not self.connect():
            return

        recv_thread = threading.Thread(target=self._receive_loop, daemon=True)
        recv_thread.start()

        print("Connected! Waiting for server…\n")

        try:
            while not self._stop_event.is_set():
                try:
                    line = input("> ")
                except EOFError:
                    break
                if self._stop_event.is_set():
                    break
                if not self._send(line):
                    print("[error] Failed to send — disconnecting.")
                    break
                if line.strip().lower() in ("/quit", "/exit"):
                    break
        except KeyboardInterrupt:
            self._send("/quit")
        finally:
            self._running = False
            self._stop_event.set()
            try:
                self._sock.close()
            except OSError:
                pass
            print("\n[bye]")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="TCP Chat Client")
    parser.add_argument("--host", default=HOST)
    parser.add_argument("--port", type=int, default=PORT)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.INFO)

    ChatClient(args.host, args.port).run()
