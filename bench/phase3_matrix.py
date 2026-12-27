#!/usr/bin/env python3
"""List or execute individually addressable cells. No default multi-day run and no Git operations."""

import argparse
import csv
import json
import math
from pathlib import Path
import sys
import subprocess
from lab import HERE, dump
from run import record


def catalog():
    for workers in (1, 4):
        for c in (1, 16, 128, 512):
            for method, body, reply, head in [
                *(("GET", 0, b, h) for h in (256, 2048) for b in (64, 4096, 262144)),
                ("POST", 1024, 64, 256),
                ("POST", 65536, 64, 256),
            ]:
                key = f"w{workers}-c{c}-{method.lower()}{body}-h{head}-r{reply}"
                spec = dict(
                    workers=workers,
                    connections=c,
                    method=method,
                    body=body,
                    reply=reply,
                    head=head,
                )
                yield key + "-closed", spec | {"tool": "wrk"}
                for pct in (50, 80, 95, 120):
                    yield (
                        key + f"-open{pct}",
                        spec
                        | {
                            "tool": "vegeta",
                            "percent": pct,
                            "control_cell": key + "-closed",
                        },
                    )
    # Separate one-variable ablations; do not combine lifecycle, selection and buffer mechanisms into an engine claim.
    common = dict(
        tool="wrk",
        workers=1,
        connections=16,
        method="GET",
        body=0,
        reply=64,
        head=256,
        baseline="pool",
    )
    for name in (
        "batch64",
        "no-downstream-keepalive",
        "no-upstream-keepalive",
        "least-connections",
        "consistent-hash",
    ):
        yield "ablate-" + name, common | {"arms": "pool:" + name}
    for typ in ("slow-reader", "overload"):
        yield "stress-" + typ, common | {"baseline": "epoll", "condition": typ}


def derive(path, pct):
    # Calibrate using the least sustainable arm, never the fastest. A capacity pilot is not a tail result.
    cfg = json.loads((path / "manifest.json").read_text())["config"]
    pair = json.loads((path / "paired.json").read_text())
    if (
        cfg["tool"] != "wrk"
        or not pair["all_arms_valid"]
        or not pair["completed_schedule"]
    ):
        raise ValueError(f"invalid closed-loop calibration {path}")
    with (path / "summary.csv").open() as f:
        rows = [
            r
            for r in csv.DictReader(f)
            if r["phase"] == "measure" and r["series"] == "compare"
        ]
    import statistics

    values = {
        arm: statistics.median(float(r["valid_rps"]) for r in rows if r["arm"] == arm)
        for arm in set(r["arm"] for r in rows)
    }
    if set(values) != {"epoll", "pool", "provided", "nginx"}:
        raise ValueError("incomplete set of proxy capacities")
    rate = math.floor(min(values.values()) * pct / 100)
    if not 1 <= rate <= 100000:
        raise ValueError("derived offer outside supported generator range")
    return rate, {
        "derived_from": str(path),
        "calibration_mode": cfg["mode"],
        "median_valid_rps": values,
        "percent": pct,
        "rate": rate,
    }


def main(a):
    cells = dict(catalog())
    if a.action == "list":
        for k, v in cells.items():
            print(json.dumps({"id": k, **v}, ensure_ascii=False))
        return
    if not a.out or not a.cells:
        raise ValueError("--out and explicit --cell (or --all) required to start")
    ids = list(cells) if a.cells == ["all"] else a.cells
    if len(set(ids)) != len(ids) or any(i not in cells for i in ids):
        raise ValueError("invalid/duplicate cell")
    root = a.out.resolve()
    if root == HERE.parent or HERE.parent in root.parents:
        raise ValueError("out must be outside checkout")
    root.mkdir(parents=True, exist_ok=True)
    for i in ids:
        spec = cells[i].copy()
        meta = None
        dest = root / i
        if dest.exists():
            raise ValueError(f"{dest} exists; never overwrite or merge partial data")
        if "percent" in spec:
            pct = spec.pop("percent")
            source = (a.calibration or root) / spec.pop("control_cell")
            spec["rate"], meta = derive(source, pct)
            if pct > 100:
                spec["condition"] = "offered-overload"
        cmd = [
            sys.executable,
            str(HERE / "phase3.py"),
            a.mode,
            "--out",
            str(dest),
            "--binary",
            str(a.binary.resolve()),
        ]
        for name, v in spec.items():
            cmd += ["--" + name, str(v)]
        print(i, cmd, flush=True)
        result = subprocess.run(cmd)
        record(root, "cell:" + i, result.returncode)
        if dest.exists():
            dump(
                dest / "matrix-input.json",
                dict(id=i, inputs=spec, rate_calibration=meta),
            )
        if result.returncode:
            raise SystemExit(result.returncode)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=["list", "run"])
    p.add_argument("--out", type=Path)
    p.add_argument("--mode", choices=["formal", "smoke"], default="formal")
    p.add_argument(
        "--binary", type=Path, default=HERE.parent / "target/release/urproxyd"
    )
    p.add_argument("--calibration", type=Path)
    a = p.add_mutually_exclusive_group()
    a.add_argument("--cell", dest="cells", action="append")
    a.add_argument("--all", dest="cells", action="store_const", const=["all"])
    main(p.parse_args())
