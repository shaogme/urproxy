"""Only for an explicitly impaired, owned loopback fixture. No arbitrary destination."""

import argparse
import time
from origin import Handler, Origin


class Impaired(Handler):
    def serve(self):
        import re

        slow = re.fullmatch(r"/slow/([0-9a-f]{8})/262144", self.path)
        if slow:
            with self.server.guard:
                self.server.counts["slow_requests"] += 1
            self.reply(slow[1].encode() + b"x" * (262144 - 8), slow[1])
            return
        if self.server.delay_ms and self.path.startswith("/lab/"):
            time.sleep(self.server.delay_ms / 1000)
        super().serve()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--port", required=True, type=int)
    p.add_argument("--delay-ms", type=int, choices=(0, 2, 10), default=10)
    p.add_argument(
        "--bind", choices=["127.0.0.1", "10.79.0.11", "10.79.0.12"], default="127.0.0.1"
    )
    a = p.parse_args()
    s = Origin((a.bind, a.port))
    s.RequestHandlerClass = Impaired
    s.counts["slow_requests"] = 0
    s.delay_ms = a.delay_ms
    s.serve_forever()
