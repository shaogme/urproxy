#!/usr/bin/env python3
"""Publish small anonymous evidence tables, raw-file hashes and re-renderable charts, not private host/process dumps."""

import argparse
import csv
import hashlib
import html
import json
import math
from pathlib import Path
import shutil
from lab import dump
from phase3_report import graph, table


def redraw(out):
    with (out / "rounds.csv").open() as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        r["valid_rps"] = float(r["valid_rps"])
    graph(out / "throughput.svg", rows)
    paired = json.loads((out / "paired.json").read_text())
    names = ["valid_rps", "p50_ns", "p90_ns", "p99_ns", "p999_ns"]
    points = []
    for arm, vs in paired["comparisons"].items():
        for metric in names:
            d = vs[metric]
            if d["median_ratio"] is not None:
                points.append(
                    (
                        arm,
                        metric,
                        d["median_ratio"],
                        d["bootstrap95"],
                        d["qualified_comparison"],
                    )
                )
    width = 950
    height = 100 + 32 * len(points)
    x0, x1 = 175, 515
    line = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" role="img">'
        % (width, height),
        '<title>Paired candidate / reference comparisons, by whole rounds</title><rect width="100%" height="100%" fill="white"/><g font-family="sans-serif" fill="#172b4d"><text x="14" y="22" font-size="17">Candidate/reference · paired median and 95% interval · logarithmic axis</text>',
    ]
    values = [
        x for *_, med, ci, _status in points for x in ([med] + (ci or [])) if x > 0
    ] + [1.0]
    lo, hi = min(map(math.log, values)) - 0.035, max(map(math.log, values)) + 0.035

    def pos(v):
        return x0 + (math.log(v) - lo) / (hi - lo) * (x1 - x0)

    line.append(
        f'<path d="M{pos(1)} 30 V{height - 42}" stroke="#83939c" stroke-dasharray="3 3"/>'
    )
    for i, (arm, metric, m, ci, status) in enumerate(points):
        y = 52 + 32 * i
        line.append(f'<text x="14" y="{y + 5}">{html.escape(arm)} {metric}</text>')
        if ci:
            line.append(
                f'<path d="M{pos(ci[0]):.2f} {y} H{pos(ci[1]):.2f}" stroke="#4f7686" stroke-width="2"/>'
            )
        line.append(
            f'<circle cx="{pos(m):.2f}" cy="{y}" r="4" fill="#156c60"/><text x="540" y="{y + 4}">{m:.3f} · {html.escape(status)}</text>'
        )
    line.append(
        '<text x="14" y="%d" font-size="12">Higher RPS is better; lower latency is better. A missing interval is not an equivalence result.</text></g></svg>'
        % (height - 18)
    )
    (out / "paired.svg").write_text("\n".join(line) + "\n")


def sha_file(p):
    h = hashlib.sha256()
    with p.open("rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def export(src, out):
    m = json.loads((src / "manifest.json").read_text())
    cfg = m["config"]
    out.mkdir(parents=True, exist_ok=False)
    # Only intended scientific fields. No command lines, pids, Nix config, private home paths or unrelated process state.
    metadata = {
        k: m[k]
        for k in (
            "revision",
            "binary_sha256",
            "topology",
            "model",
            "nixpkgs_revision",
            "nixpkgs_nar_hash",
            "process_placement",
            "kvm_device_visible",
            "clock_ticks",
            "tools",
        )
    }
    metadata["cell"] = {k: v for k, v in cfg.items() if k not in ("out", "binary")}
    metadata["os"] = m["os"]
    metadata["benchmark_inputs_sha256"] = m["bench_sha256"]
    dump(out / "conditions.json", metadata)
    for fn in ("paired.json", "resources.csv", "schedule.json", "exit-codes.tsv"):
        shutil.copyfile(src / fn, out / fn)
    shutil.copyfile(src / "summary.csv", out / "rounds.csv")
    raw = []
    protocol = []
    with (src / "timings.csv").open() as f:
        for r in csv.DictReader(f):
            d = src / r["path"]
            phase = r["phase"]
            raw_file = d / (
                phase + (".log" if cfg["tool"] == "wrk" else ".requests.csv.gz")
            )
            item = {
                "path": str(raw_file.relative_to(src)),
                "bytes": raw_file.stat().st_size,
                "sha256": sha_file(raw_file),
            }
            if cfg["tool"] == "wrk":
                item["raw_lab"] = next(
                    x for x in raw_file.read_text().splitlines() if x.startswith("LAB ")
                )
            raw.append(item)
            config = next(
                (p for p in (d / "server.toml", d / "nginx.conf") if p.is_file()), None
            )
            origins = json.loads((d / (phase + "-origins.json")).read_text())
            fx = json.loads((d / "fixture.json").read_text())
            protocol.append(
                {
                    "path": r["path"],
                    "phase": phase,
                    "actual_backend": fx["selected"],
                    "origin_requests": [x["requests"] for x in origins],
                    "origin_new_data_connections": [x["connections"] for x in origins],
                    "invalid_posts": sum(x["bad_bodies"] for x in origins),
                    "config_sha256": sha_file(config) if config else None,
                }
            )
    table(out / "raw-index.csv", raw)
    dump(out / "protocol.json", protocol)
    redraw(out)


if __name__ == "__main__":
    a = argparse.ArgumentParser(description=__doc__)
    a.add_argument("action", choices=["export", "redraw"])
    a.add_argument("path", type=Path)
    a.add_argument("--out", type=Path)
    v = a.parse_args()
    if v.action == "export":
        if not v.out:
            a.error("--out required for export")
        export(v.path, v.out)
    else:
        redraw(v.path)
