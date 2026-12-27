#!/usr/bin/env python3
"""Stream unique deterministic Vegeta targets; do not stage N copies of a 64 KiB POST."""

import base64
import json
import os
import sys


def emit(spec, output):
    base = {}
    method, bodylen, reply, headlen, address = (
        spec[k] for k in ("method", "body", "reply", "head", "address")
    )
    common = {
        "Host": ["urproxy.lab"],
        "User-Agent": ["urproxy-lab"],
        "Accept-Encoding": ["identity"],
    }
    if spec.get("close"):
        common["Connection"] = ["close"]
    head = f"{method} /lab/00000000/{reply} HTTP/1.1\r\n" + "".join(
        f"{k}: {v[0]}\r\n" for k, v in common.items()
    )
    if bodylen:
        head += f"Content-Length: {bodylen}\r\n"
        base["body"] = base64.b64encode(b"p" * bodylen).decode()
    padding = headlen - len(head) - len("X-Pad: \r\n\r\n")
    if padding < 0:
        raise ValueError("request head budget too small")
    base.update(method=method, header=common | {"X-Pad": ["x" * padding]})
    # The large body and pad do not change; only emit a different URL per result.
    prefix = (
        json.dumps(base, separators=(",", ":"))[:-1].encode()
        + b',"url":"http://'
        + address.encode()
        + b"/lab/"
    )
    suffix = f'/{reply}"}}\n'.encode()
    for i in range(1 << 32):
        output.write(prefix + f"{i:08x}".encode() + suffix)
    raise ValueError("per-arm request ID exhausted")


if __name__ == "__main__":
    try:
        with open(sys.argv[1]) as spec:
            emit(json.load(spec), sys.stdout.buffer)
    except BrokenPipeError:
        # An attack stops consuming at its scheduled deadline.
        with open(os.devnull, "wb") as sink:
            os.dup2(sink.fileno(), sys.stdout.fileno())
