#!/usr/bin/env python3
"""Mechanism check: does the pause precede headers or the body? No primary timing or remote target."""

import argparse
import csv
import os
from pathlib import Path
import socket
import statistics
import time
from types import SimpleNamespace
from lab import HERE, dump, sha
from run import record
from phase3_fixture import cpu_roles, fixture


def sample(addr, prompt_ack):
    rows = []
    with socket.create_connection(addr, timeout=3) as s:
        for i in range(65):
            key = f"{i:08x}"
            start = time.monotonic_ns()
            s.sendall(
                f"GET /lab/{key}/64 HTTP/1.1\r\nHost: urproxy.lab\r\n\r\n".encode()
            )
            data = bytearray()
            while b"\r\n\r\n" not in data:
                b = s.recv(16384)
                if not b or len(data) > 16384:
                    raise ValueError("header truncated/oversized")
                data.extend(b)
            head_at = time.monotonic_ns()
            head, body = data.split(b"\r\n\r\n", 1)
            if (
                not head.startswith(b"HTTP/1.1 200 ")
                or b"content-length: 64" not in head.lower()
            ):
                raise ValueError("invalid response")
            if prompt_ack:
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_QUICKACK, 1)
            while len(body) < 64:
                part = s.recv(64 - len(body))
                if not part:
                    raise ValueError("early EOF")
                body.extend(part)
            done = time.monotonic_ns()
            if bytes(body) != key.encode() + b"x" * 56:
                raise ValueError("wrong response")
            if i:
                rows.append(
                    {
                        "ordinal": i,
                        "head_us": (head_at - start) / 1000,
                        "head_to_body_us": (done - head_at) / 1000,
                        "total_us": (done - start) / 1000,
                    }
                )
    return rows


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--before", type=Path, required=True)
    p.add_argument("--after", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    root = args.out.resolve()
    if root == HERE.parent or HERE.parent in root.parents:
        raise ValueError("raw outside checkout")
    root.mkdir(parents=True, exist_ok=False)
    roles = cpu_roles()
    results = []
    for name, old, ack in [
        ("old-default-1", True, False),
        ("new-default-1", False, False),
        ("old-quickack", True, True),
        ("new-quickack", False, True),
        ("new-default-2", False, False),
        ("old-default-2", True, False),
    ]:
        dest = root / name
        dest.mkdir()
        a = SimpleNamespace(
            workers=1,
            connections=1,
            binary=(args.before if old else args.after).resolve(),
        )
        try:
            with fixture(dest, a, "epoll", roles) as (_, addr, _, _):
                prior = os.sched_getaffinity(0)
                os.sched_setaffinity(0, roles["client"])
                try:
                    rows = sample(addr, ack)
                finally:
                    os.sched_setaffinity(0, prior)
            with (dest / "segments.csv").open("w", newline="") as f:
                w = csv.DictWriter(f, rows[0])
                w.writeheader()
                w.writerows(rows)
            results.append(
                {
                    "lane": name,
                    "production_binary_sha256": sha(a.binary),
                    "n": len(rows),
                    **{
                        k + "_median": statistics.median(row[k] for row in rows)
                        for k in ("head_us", "head_to_body_us", "total_us")
                    },
                }
            )
            record(root, name, 0)
        except BaseException:
            record(root, name, 1)
            raise
    dump(root / "results.json", results)
