"""Raw TCP socket client for the NetHub line protocol — pure stdlib, no deps.

Demonstrates the lowest-level networking style in the project: a blocking
socket speaking a newline-delimited text protocol. Messages you send here
appear live in the browser chat, and browser/REST messages appear here.

Usage:
    python -m clients.tcp_client [nick] [host] [port]
"""
from __future__ import annotations

import socket
import sys
import threading

HOST = "127.0.0.1"
PORT = 9099


def reader(sock: socket.socket) -> None:
    """Print everything the server pushes to us."""
    buf = b""
    while True:
        chunk = sock.recv(4096)
        if not chunk:
            print("\n[disconnected]")
            return
        buf += chunk
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            print(line.decode(errors="replace"))


def main() -> None:
    nick = sys.argv[1] if len(sys.argv) > 1 else "tcp-bot"
    host = sys.argv[2] if len(sys.argv) > 2 else HOST
    port = int(sys.argv[3]) if len(sys.argv) > 3 else PORT

    with socket.create_connection((host, port)) as sock:
        threading.Thread(target=reader, args=(sock,), daemon=True).start()
        sock.sendall(f"NICK {nick}\n".encode())
        print(f"Connected as {nick}. Type a message and press Enter (Ctrl-C to quit).")
        try:
            for line in sys.stdin:
                line = line.strip()
                if line:
                    sock.sendall(f"MSG {line}\n".encode())
        except KeyboardInterrupt:
            sock.sendall(b"QUIT\n")


if __name__ == "__main__":
    main()
