#!/usr/bin/env python3
"""One second KVM topology rehearsal, not formal timing. Control plane starts the verified daemon."""

import argparse
from pathlib import Path
from analyze import wrk
from lab import dump
from phase3_fixture import proof
from phase3_report import opensummary
from phase3_stream import attack
from run import closed, record

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument(
        "--arm",
        choices=("direct1", "direct2", "epoll", "pool", "provided", "nginx"),
        required=True,
    )
    p.add_argument("--out", type=Path, required=True)
    a = p.parse_args()
    a.out.mkdir(parents=True, exist_ok=False)
    a.method = "GET"
    a.body = 0
    a.reply = 64
    a.head = 256
    a.rate = 64
    a.connections = 16
    a.threads = 2
    origins = [("10.79.0.11", 18081), ("10.79.0.12", 18081)]
    addr = (
        origins[int(a.arm[-1]) - 1]
        if a.arm.startswith("direct")
        else ("10.79.0.10", 18080)
    )
    try:
        counts = proof(addr, origins, not a.arm.startswith("direct"), True)
        closed(a, a.out, "closed", addr, 1)
        attack(a, a.out, "open", addr, 1)
        c = wrk(a.out, "closed")
        o = opensummary(a.out, "open", 1, 64)
        if (
            c["success"] < 1
            or any(
                c[k]
                for k in (
                    "nonvalid_http",
                    "timeouts",
                    "connect_errors",
                    "read_errors",
                    "write_errors",
                )
            )
            or o["success"] != 64
            or o["missing_offers"]
        ):
            raise ValueError("invalid workload")
        dump(
            a.out / "result.json",
            dict(rehearsal=True, arm=a.arm, origin_reuse=counts, closed=c, opened=o),
        )
        record(a.out, "run", 0)
    except BaseException:
        record(a.out, "run", 1)
        raise
