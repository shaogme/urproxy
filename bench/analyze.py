#!/usr/bin/env python3
"""Rebuild derived tables from raw arm results. Sampling unit for intervals is a paired round."""

import argparse
import base64
import csv
import json
import math
import random
import statistics
from pathlib import Path
from urllib.parse import urlsplit

from lab import dump


def rank(sorted_values, q):
    return (
        sorted_values[math.ceil(q * len(sorted_values)) - 1] if sorted_values else None
    )


def interval(ratios, seed):
    rng = random.Random(seed)
    estimates = sorted(
        statistics.median(rng.choices(ratios, k=len(ratios))) for _ in range(5000)
    )
    return [rank(estimates, 0.025), rank(estimates, 0.975)]


def wrk(out, step):
    lines = [
        s
        for s in (out / (step + ".log")).read_text().splitlines()
        if s.startswith("LAB ")
    ]
    if len(lines) != 1:
        raise ValueError(f"{step}: missing/duplicate wrk application oracle")
    dur, n, ok, bad, connect, read, write, status, timeout = map(
        int, lines[0].split()[1:]
    )
    if ok + bad != n or not dur:
        raise ValueError(f"{step}: incomplete wrk oracle")
    return {
        "attempts": None,  # wrk counts completed responses, not every socket attempt
        "responses": n,
        "success": ok,
        "nonvalid_http": bad,
        "connect_errors": connect,
        "read_errors": read,
        "write_errors": write,
        "status_errors": status,
        "timeouts": timeout,
        "duration_s": dur / 1e6,
        "valid_rps": ok / (dur / 1e6),
        "p50_ns": None,
        "p90_ns": None,
        "p99_ns": None,
        "p999_ns": None,
        "tail_note": "wrk has no per-request successful samples",
    }


def vegeta(out, step, seconds):
    ns = []
    tickets = set()
    bad_status = bad_body = errors = timeouts = n = 0
    with (out / (step + ".jsonl")).open() as f:
        for line in f:
            result = json.loads(line)
            n += 1
            if result["error"]:
                errors += 1
                timeouts += int(
                    "timeout" in result["error"].lower()
                    or "deadline exceeded" in result["error"].lower()
                )
                continue
            if result["code"] != 200:
                bad_status += 1
                continue
            _, _, ticket, size = urlsplit(result["url"]).path.split("/")
            data = base64.b64decode(result["body"], validate=True)
            seq = next(
                (
                    v
                    for k, v in (result.get("headers") or {}).items()
                    if k.lower() == "x-lab-seq"
                ),
                [],
            )
            if ticket in tickets:
                raise ValueError(f"{step}: duplicate result ticket {ticket}")
            tickets.add(ticket)
            if data != ticket.encode() + b"x" * (int(size) - 8) or seq != [ticket]:
                bad_body += 1
                continue
            ns.append(result["latency"])
    ns.sort()
    return {
        "attempts": n,
        "success": len(ns),
        "nonvalid_http": bad_body + bad_status,
        "connect_errors": None,
        "read_errors": None,
        "write_errors": None,
        "status_errors": bad_status,
        "timeouts": timeouts,
        "other_or_timeout_errors": errors,
        "duration_s": seconds,
        "valid_rps": len(ns) / seconds,
        "emitted_rps": n / seconds,
        "p50_ns": rank(ns, 0.50),
        "p90_ns": rank(ns, 0.90),
        "p99_ns": rank(ns, 0.99),
        "p999_ns": rank(ns, 0.999) if len(ns) >= 100000 else None,
        "tail_note": "conditional on valid successful responses; p999 requires 100000 in this arm/round",
    }


def analyze(out):
    with (out / "timings.csv").open() as file:
        rows = list(csv.DictReader(file))
    config = json.loads((out / "manifest.json").read_text())["config"]
    results = []
    for row in rows:
        result = (
            wrk(out, row["step"])
            if row["tool"] == "wrk"
            else vegeta(out, row["step"], int(row["requested_seconds"]))
        )
        if row["tool"] == "vegeta":
            offered = int(config["rate"]) * int(row["requested_seconds"])
            result["scheduled_requests"] = offered
            result["missing_offers"] = max(0, offered - result["attempts"])
        results.append(row | result)
    with (out / "summary.csv").open("w", newline="") as file:
        fields = list(dict.fromkeys(k for r in results for k in r))
        w = csv.DictWriter(file, fields)
        w.writeheader()
        w.writerows(results)
    seed = int(config["seed"])
    summary = {}
    valid = all(
        r["success"] > 0
        and not r.get("missing_offers")
        and r["nonvalid_http"] == 0
        and not r.get("other_or_timeout_errors")
        and not any(
            r.get(k)
            for k in (
                "timeouts",
                "read_errors",
                "write_errors",
                "connect_errors",
                "status_errors",
            )
        )
        for r in results
    )
    for series in ["aa", "compare"]:
        cells = {}
        for row in results:
            if row["series"] == series and row["phase"] == "measure":
                cells.setdefault(row["round"], {})[row["side"]] = row
        if not cells or not all(set(cell) == {"0", "1"} for cell in cells.values()):
            raise ValueError("incomplete paired arms")
        items = {}
        for metric in ["valid_rps", "p50_ns", "p90_ns", "p99_ns", "p999_ns"]:
            pairs = [
                c["1"][metric] / c["0"][metric]
                for c in cells.values()
                if c["0"][metric] and c["1"][metric] is not None
            ]
            items[metric] = {
                "rounds": len(pairs),
                "ratio": statistics.median(pairs) if pairs else None,
                "paired95": interval(pairs, seed)
                if valid and len(pairs) >= 7 and len(pairs) == len(cells)
                else None,
            }
        summary[series] = items
    aa = summary["aa"]["valid_rps"]["paired95"]
    summary.update(
        aa_throughput_stable=bool(aa and aa[0] >= 0.95 and aa[1] <= 1.05),
        all_arms_valid=valid,
        conclusions="Control=Nginx/Nginx; compare=Nginx/direct, diagnostic only. No UrProxy performance conclusion.",
    )
    dump(out / "paired.json", summary)
    if not valid:
        raise ValueError(
            "invalid/failed arm: see raw logs, counters.csv and summary.csv; comparisons invalid"
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    analyze(parser.parse_args().out)
