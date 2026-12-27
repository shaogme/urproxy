"""One slow downstream peer with a small kernel receive window, never an external target."""

import argparse
import json
import signal
import socket
import time


def run(port, host):
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    total = responses = 0
    with socket.socket() as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        s.settimeout(0.5)
        s.connect((host, port))
        f = s.makefile("rb")
        while running:
            token = f"{responses:08x}"
            s.sendall(
                f"GET /slow/{token}/262144 HTTP/1.1\r\nHost: urproxy.lab\r\n\r\n".encode()
            )
            status = f.readline()
            headers = {}
            while (ln := f.readline()) not in (b"\r\n", b""):
                k, v = ln.decode("ascii").split(":", 1)
                headers[k.lower()] = v.strip()
            if (
                not status.startswith(b"HTTP/1.1 200 ")
                or headers.get("content-length") != "262144"
            ):
                raise ValueError(status)
            remaining = 262144
            while remaining and running:
                data = f.read(min(256, remaining))
                expected = (
                    token.encode() + b"x" * (len(data) - 8)
                    if remaining == 262144
                    else b"x" * len(data)
                )
                if not data or data != expected:
                    raise ValueError("slow response truncated or incorrect")
                remaining -= len(data)
                total += len(data)
                time.sleep(0.020)
            responses += int(remaining == 0)
        print(
            json.dumps(
                dict(
                    bytes_verified=total,
                    completed=responses,
                    receive_buffer=s.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF),
                )
            ),
            flush=True,
        )


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--port", type=int, required=True)
    a.add_argument(
        "--host",
        choices=["127.0.0.1", "10.79.0.10", "10.79.0.11", "10.79.0.12"],
        default="127.0.0.1",
    )
    opts = a.parse_args()
    run(opts.port, opts.host)
