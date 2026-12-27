#!/usr/bin/env python3
"""Observe emitted HTTP bytes at a controlled TCP peer; do not infer wire size from generator flags."""

import argparse
from pathlib import Path
import socketserver
import threading
from types import SimpleNamespace
from phase3_stream import attack
from run import closed, record
from lab import HERE, dump


class Receiver(socketserver.StreamRequestHandler):
    def handle(self):
        while True:
            request = self.rfile.readline(4096)
            if not request:
                return
            total = len(request)
            headers = {}
            while True:
                line = self.rfile.readline(8192)
                total += len(line)
                if line == b"\r\n":
                    break
                if not line or total > 32768:
                    return
                key, val = line.split(b":", 1)
                headers[key.lower()] = val.strip()
            _, target, _ = request.split()
            _, _, ticket, size = target.split(b"/")
            n = int(headers.get(b"content-length", b"0"))
            body = self.rfile.read(n)
            spec = self.server.spec
            with self.server.lock:
                self.server.n += 1
                if self.server.n == 1:
                    self.server.first = {
                        "head_bytes": total,
                        "body_bytes": n,
                        "first_request_line": request.decode("ascii").strip(),
                        "host": headers[b"host"].decode("ascii"),
                    }
                if (
                    total != spec.head
                    or n != spec.body
                    or headers[b"host"] != b"urproxy.lab"
                    or body != b"p" * n
                    or int(size) != spec.reply
                ):
                    self.server.fail += 1
            data = ticket + b"x" * (int(size) - len(ticket))
            msg = (
                b"HTTP/1.1 200 OK\r\nX-Lab-Seq: "
                + ticket
                + b"\r\nContent-Length: "
                + size
                + b"\r\n\r\n"
                + data
            )
            try:
                self.wfile.write(msg)
            except OSError:
                return


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", required=True, type=Path)
    root = p.parse_args().out.resolve()
    if root == HERE.parent or HERE.parent in root.parents:
        raise ValueError("out must be outside checkout")
    root.mkdir(parents=True, exist_ok=False)
    bad = 0
    for method, body, reply, head in (
        ("GET", 0, 64, 256),
        ("GET", 0, 262144, 2048),
        ("POST", 1024, 64, 256),
        ("POST", 65536, 64, 2048),
    ):
        a = SimpleNamespace(
            method=method,
            body=body,
            reply=reply,
            head=head,
            threads=1,
            connections=1,
            rate=4,
        )
        for tool in ("wrk", "vegeta"):
            key = f"{tool}-{method}{body}-h{head}-r{reply}"
            dest = root / key
            dest.mkdir()
            with socketserver.ThreadingTCPServer(("127.0.0.1", 0), Receiver) as serv:
                serv.daemon_threads = True
                serv.spec = a
                serv.n = 0
                serv.fail = 0
                serv.first = {}
                serv.lock = threading.Lock()
                thread = threading.Thread(
                    target=serv.serve_forever, args=(0.02,), daemon=True
                )
                thread.start()
                try:
                    if tool == "vegeta":
                        attack(a, dest, "wire", serv.server_address, 1)
                    else:
                        closed(a, dest, "wire", serv.server_address, 1)
                finally:
                    serv.shutdown()
                    thread.join()
                dump(
                    dest / "wire.json",
                    dict(
                        expected=vars(a),
                        first=serv.first,
                        requests=serv.n,
                        mismatched=serv.fail,
                    ),
                )
                ok = serv.n > 0 and serv.fail == 0
                record(root, key, 0 if ok else 1)
                bad += not ok
    if bad:
        raise SystemExit(f"{bad} wire mismatches; not a matched cell")
