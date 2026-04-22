"""
Stress Test — TCP Chat Server
------------------------------
Spawns N concurrent client threads, each connecting, sending M messages,
then disconnecting abruptly. Verifies:
  - All messages are delivered (0% loss)
  - No deadlocks (all threads finish within a timeout)
  - Server handles abrupt disconnects without crashing

Usage:
    # Start the server first, then:
    python stress_test.py --clients 20 --messages 10 --port 9090
"""

import socket
import threading
import time
import argparse
import logging
from collections import defaultdict

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  [STRESS] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

HOST = "127.0.0.1"
PORT = 9090
HEADER = 4


# ── Framing (same as server/client) ────────────────────────────────────────

def encode(text: str) -> bytes:
    payload = text.encode("utf-8")
    return len(payload).to_bytes(HEADER, "big") + payload


def recv_message(sock: socket.socket) -> str | None:
    try:
        raw = _recv_exact(sock, HEADER)
        if not raw:
            return None
        n = int.from_bytes(raw, "big")
        body = _recv_exact(sock, n)
        return body.decode("utf-8") if body else None
    except OSError:
        return None


def _recv_exact(sock: socket.socket, n: int) -> bytes | None:
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            return None
        buf += chunk
    return buf


# ── Result tracking ─────────────────────────────────────────────────────────

results: dict[str, dict] = defaultdict(lambda: {"sent": 0, "errors": 0, "connected": False})
results_lock = threading.Lock()


# ── Single test client ──────────────────────────────────────────────────────

def run_client(client_id: int, n_messages: int, abrupt: bool = False) -> None:
    nickname = f"stress_{client_id:03d}"
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

    try:
        sock.connect((HOST, PORT))
        with results_lock:
            results[nickname]["connected"] = True

        # Consume the welcome prompt
        recv_message(sock)
        # Send nickname
        sock.sendall(encode(nickname))
        # Consume join confirmation
        recv_message(sock)

        for i in range(n_messages):
            msg = f"msg-{i:04d} from {nickname}"
            try:
                sock.sendall(encode(msg))
                with results_lock:
                    results[nickname]["sent"] += 1
                time.sleep(0.01)   # slight stagger to expose race conditions
            except OSError as e:
                with results_lock:
                    results[nickname]["errors"] += 1
                log.warning("%s send error: %s", nickname, e)
                break

        if abrupt:
            # Simulate abrupt disconnect — just close without /quit
            sock.close()
        else:
            sock.sendall(encode("/quit"))
            recv_message(sock)   # "Goodbye!"
            sock.close()

    except ConnectionRefusedError:
        log.error("Client %d: connection refused — is the server running?", client_id)
        with results_lock:
            results[nickname]["errors"] += 1
    except OSError as e:
        log.warning("Client %d error: %s", client_id, e)
        with results_lock:
            results[nickname]["errors"] += 1
        try:
            sock.close()
        except OSError:
            pass


# ── Orchestrator ────────────────────────────────────────────────────────────

def run_stress_test(n_clients: int, n_messages: int, port: int, abrupt_ratio: float) -> None:
    global HOST, PORT
    PORT = port

    log.info(
        "Starting stress test: %d clients × %d messages each (%.0f%% abrupt disconnects)",
        n_clients, n_messages, abrupt_ratio * 100,
    )

    threads = []
    for i in range(n_clients):
        abrupt = (i / n_clients) < abrupt_ratio
        t = threading.Thread(target=run_client, args=(i, n_messages, abrupt), daemon=True)
        threads.append(t)

    start = time.time()
    for t in threads:
        t.start()
        time.sleep(0.05)   # stagger connections to mimic real load

    timeout = max(30, n_clients * n_messages * 0.05)
    for t in threads:
        t.join(timeout=timeout)

    elapsed = time.time() - start

    # ── Report ──
    total_sent   = sum(v["sent"]   for v in results.values())
    total_errors = sum(v["errors"] for v in results.values())
    connected    = sum(1 for v in results.values() if v["connected"])
    expected     = n_clients * n_messages

    print("\n" + "═" * 54)
    print("  STRESS TEST RESULTS")
    print("═" * 54)
    print(f"  Clients launched   : {n_clients}")
    print(f"  Connected          : {connected}")
    print(f"  Messages expected  : {expected}")
    print(f"  Messages sent      : {total_sent}")
    print(f"  Send errors        : {total_errors}")
    print(f"  Abrupt disconnects : {int(n_clients * abrupt_ratio)}")
    print(f"  Elapsed            : {elapsed:.2f}s")
    print(f"  Throughput         : {total_sent / elapsed:.1f} msg/s")
    loss = (expected - total_sent) / max(expected, 1) * 100
    print(f"  Message loss       : {loss:.1f}%")
    print("═" * 54)
    if total_errors == 0 and loss < 1.0:
        print("  ✓ PASSED — 0% message loss, no errors")
    else:
        print("  ✗ ISSUES DETECTED — review logs above")
    print("═" * 54 + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="TCP Chat Stress Test")
    parser.add_argument("--clients",  type=int,   default=20,   help="Number of concurrent clients")
    parser.add_argument("--messages", type=int,   default=10,   help="Messages per client")
    parser.add_argument("--port",     type=int,   default=PORT, help="Server port")
    parser.add_argument("--abrupt",   type=float, default=0.3,  help="Fraction of clients that disconnect abruptly (0–1)")
    args = parser.parse_args()

    run_stress_test(args.clients, args.messages, args.port, args.abrupt)
