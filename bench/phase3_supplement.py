#!/usr/bin/env python3
"""Collect selected small controls and observations for a thesis appendix; do not export host process dumps."""

import argparse
import csv
import json
from pathlib import Path
import re

from phase3_export import sha_file
from phase3_report import table


def rows(path):
    with path.open() as f:
        return list(csv.DictReader(f))


def read(path):
    return json.loads(path.read_text())


def screen(kind, src):
    # Preserve invalid or overloaded arms, not just successful controls.
    stats = read(src / "paired.json")
    cfg = read(src / "manifest.json")["config"]
    for r in rows(src / "summary.csv"):
        if r["phase"] != "measure" or r["series"] == "aa":
            continue
        path = src / r["path"]
        compact = {
            k: r.get(k)
            for k in (
                "series",
                "arm",
                "round",
                "valid",
                "attempts",
                "success",
                "valid_rps",
                "nonvalid_http",
                "timeouts",
                "connect_errors",
                "read_errors",
                "write_errors",
                "transport_errors",
                "missing_offers",
                "extra_offers",
                "origin_requests",
                "origin_connections",
                "steady_valid_rps",
                "ending_drain_s",
            )
        }
        compact.update(
            screen=kind,
            mode=cfg["mode"],
            seconds=cfg["seconds"],
            workers=cfg["workers"],
            tool=cfg["tool"],
            connections_limit=cfg["connections"],
            recorded_rate=r.get("rate") if cfg["tool"] == "vegeta" else None,
            head=cfg["head"],
            request_body=cfg["body"],
            reply_body=cfg["reply"],
            method=cfg["method"],
            condition=cfg.get("condition", "normal"),
            control_headroom=stats["origin_and_loadgen_control_headroom"],
        )
        if (path / "slow.log").is_file():
            d = json.loads((path / "slow.log").read_text().strip())
            compact["slow_flow_verified_bytes"] = d["bytes_verified"]
            compact["slow_flow_complete"] = d["completed"]
        yield compact


def observations(src):
    for f in sorted(src.glob("*/observation.json")):
        d = read(f)
        out = {
            k: d.get(k)
            for k in (
                "kind",
                "arm",
                "success",
                "target_sha256",
                "nonvalid_http",
                "timeouts",
                "traced_syscalls_lifetime",
                "syscalls_per_verified_request_including_startup",
                "io_uring_enter_syscalls",
            )
        }
        out.update(d.get("actual_rings", {}))
        pools = d.get("app_buffer_pools", [])
        if pools:
            out["buffer_sample_n_pools"] = len(pools)
            out["max_app_leases_in_one_observed_pool"] = max(
                x["max_user_leases"] for x in pools
            )
            out["max_single_pool_budget_bytes"] = max(
                x["blocks"] * x["bytes_each"] for x in pools
            )
            out["app_leases_at_shutdown"] = sum(x["live_at_drop"] for x in pools)
        out.update(
            {
                k: v
                for k, v in d["resources"].items()
                if k.endswith(("_cpu_seconds", "_rss_sum_kib", "_fd_sum"))
                or k.startswith("cpu_set_")
            }
        )
        if "pmu" in d:
            out["user_pmu_available"] = d["pmu"].get("available")
            file = f.parent / "pmu.txt"
            if file.exists():
                vals = [line.split(";") for line in file.read_text().splitlines()]
                for opts in vals:
                    if (
                        len(opts) < 3
                        or opts[2] not in ("cycles:u", "instructions:u")
                        or not re.fullmatch(r"[0-9.]+", opts[0])
                    ):
                        continue
                    out[opts[2]] = float(opts[0])
            out["vmstat_available"] = d["vmstat"].get("available")
        out["source_sha256"] = sha_file(f)
        yield out


def main(c):
    c.out.mkdir(parents=True, exist_ok=False)
    tests = []
    for raw in c.screen:
        label, eq, rawpath = raw.partition("=")
        if eq != "=" or not label:
            raise ValueError("--screen NAME=DIR required")
        tests.extend(screen(label, Path(rawpath)))
    if tests:
        table(c.out / "screens.csv", tests)
    details = [r for p in c.observe for r in observations(p)]
    if details:
        table(c.out / "observers.csv", details)
    if c.tcp:
        table(c.out / "tcp-segments.csv", read(c.tcp / "results.json"))
    if c.wire:
        data = []
        for f in sorted(c.wire.glob("*/wire.json")):
            d = read(f)
            row = {
                "generator_cell": f.parent.name,
                "n": d["requests"],
                "wire_mismatches": d["mismatched"],
                "source_sha256": sha_file(f),
            }
            row.update({k: d["first"].get(k) for k in ("head_bytes", "body_bytes")})
            row.update(
                {k: d["expected"][k] for k in ("method", "head", "body", "reply")}
            )
            data.append(row)
        table(c.out / "wire.csv", data)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", required=True, type=Path)
    p.add_argument("--screen", action="append", default=[])
    p.add_argument("--observe", action="append", default=[], type=Path)
    p.add_argument("--tcp", type=Path)
    p.add_argument("--wire", type=Path)
    main(p.parse_args())
