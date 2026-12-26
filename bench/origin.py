"""Owned synthetic HTTP/1.1 origin. Never used as a proxy."""

import argparse
import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Origin(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address):
        super().__init__(address, Handler)
        self.guard = threading.Lock()
        self.counts = {"connections": 0, "requests": 0, "bad_bodies": 0}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True
    counted = False

    def log_message(self, *_):
        pass

    def do_GET(self):
        self.serve()

    def do_HEAD(self):
        self.serve()

    def do_POST(self):
        self.serve()

    def serve(self):
        if self.path == "/stats":
            with self.server.guard:
                body = json.dumps(self.server.counts).encode()
            self.reply(body)
            return
        match = re.fullmatch(r"/lab/([0-9a-f]{8})/(64|4096|262144)", self.path)
        if not match or self.headers.get("Transfer-Encoding"):
            self.send_error(400)
            return
        token, size = match.groups()
        try:
            n = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self.send_error(400)
            return
        if not 0 <= n <= 65536 or (self.command == "POST" and n not in (1024, 65536)):
            self.send_error(400)
            return
        valid = self.rfile.read(n) == b"p" * n
        with self.server.guard:
            self.server.counts["connections"] += int(not self.counted)
            self.counted = True
            self.server.counts["requests"] += 1
            self.server.counts["bad_bodies"] += int(not valid)
        if not valid:
            self.send_error(422)
            return
        self.reply(token.encode() + b"x" * (int(size) - 8), token)

    def reply(self, body, token=None):
        self.send_response(200)
        if token is not None:
            self.send_header("X-Lab-Seq", token)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--bind", choices=["127.0.0.1", "10.79.0.11", "10.79.0.12"], default="127.0.0.1"
    )
    parser.add_argument("--port", type=int, required=True)
    options = parser.parse_args()
    Origin((options.bind, options.port)).serve_forever()
