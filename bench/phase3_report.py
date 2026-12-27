#!/usr/bin/env python3
"""Recompute paired intervals, gates, resource deltas and SVGs from original evidence (stdlib only)."""

import argparse
import csv
import datetime as dt
import gzip
import html
import json
import math
from pathlib import Path
import re
import statistics
from analyze import interval, rank, wrk
from lab import dump

METRICS = ("valid_rps", "p50_ns", "p90_ns", "p99_ns", "p999_ns")


def table(path, rows):
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, list(dict.fromkeys(k for row in rows for k in row)))
        w.writeheader()
        w.writerows(rows)


def opensummary(path, phase, seconds, rate):
    ns = []
    tids = set()
    serials = set()
    counts = {}
    packets = 0
    # Actual start/end and drain after scheduled interval: do not equate an eventually returned row with on-time delivery.
    stamp = []
    offered = seconds * rate
    with gzip.open(path / (phase + ".requests.csv.gz"), "rt", newline="") as f:
        for row in csv.DictReader(f):
            seq = int(row["seq"])
            tid = row["ticket"]
            packets += 1
            code = row["verdict"]
            l = int(row["latency_ns"])
            t = dt.datetime.fromisoformat(row["timestamp"]).timestamp()
            if not math.isfinite(t) or l < 0 or seq in serials or (tid and tid in tids):
                raise ValueError("invalid/duplicated observation")
            serials.add(seq)
            if tid:
                tids.add(tid)
            counts[code] = counts.get(code, 0) + 1
            stamp.append((t, t + l * 1e-9, code == "ok"))
            if code == "ok":
                ns.append(l)
    if serials != set(range(packets)):
        raise ValueError("missing Vegeta result sequence")
    ns.sort()
    start = min((a for a, _, _ in stamp), default=0)
    end = max((b for _, b, _ in stamp), default=0)
    good = len(ns)
    in_window = sum(v and t <= start + seconds for _, t, v in stamp)
    return dict(
        attempts=packets,
        success=good,
        nonvalid_http=sum(
            v for k, v in counts.items() if k not in ("ok", "timeout", "transport")
        ),
        timeouts=counts.get("timeout", 0),
        transport_errors=counts.get("transport", 0),
        scheduled_requests=offered,
        missing_offers=max(0, offered - packets),
        extra_offers=max(0, packets - offered),
        emitted_rps=packets / seconds,
        valid_rps=good / seconds,
        steady_completions=in_window,
        steady_valid_rps=in_window / seconds,
        observed_span_seconds=end - start,
        ending_drain_s=max(0, end - start - seconds),
        issued_span_s=max((a - start for a, _, _ in stamp), default=0),
        p50_ns=rank(ns, 0.5),
        p90_ns=rank(ns, 0.9),
        p99_ns=rank(ns, 0.99),
        p999_ns=rank(ns, 0.999) if good >= 100000 else None,
        tail_note="successful full responses only; p999 requires >=100000 per arm and round",
    )


def prom(path):
    if not path.exists():
        return {}
    ans = {}
    for line in path.read_text().splitlines():
        if not line or line[0] == "#":
            continue
        key, val = line.rsplit(" ", 1)
        ans[key] = float(val)
    return ans


def valid(row):
    keys = (
        "nonvalid_http",
        "connect_errors",
        "read_errors",
        "write_errors",
        "timeouts",
        "status_errors",
        "transport_errors",
        "missing_offers",
        "extra_offers",
    )
    return (
        row["success"] > 0
        and not any(row.get(k) for k in keys)
        and row["origin_bad_bodies"] == 0
        and 0 <= row["origin_requests"] - row["success"] <= row["connections"]
    )


def resample(values, seed):
    return interval(values, seed) if len(values) >= 7 else None


def cpu_pid(info):
    data = info.get("stat")
    fields = (
        data.rsplit(") ", 1)[1].split()
        if isinstance(data, str) and ") " in data
        else []
    )
    return int(fields[11]) + int(fields[12]) if len(fields) > 12 else None


def syssoft(info, cpus):
    s = info["softirqs"]
    ticks = info["stat"]
    if not isinstance(s, str) or not isinstance(ticks, str):
        return {}
    cols = (
        [int(t[3:]) for t in s.splitlines()[0].split() if t.startswith("CPU")]
        if s.strip()
        else []
    )
    if not set(cpus) <= set(cols):
        return {}
    result = {}
    for name in ("NET_RX", "NET_TX"):
        line = next(
            (
                x.split(":", 1)[1].split()
                for x in s.splitlines()
                if x.strip().startswith(name + ":")
            ),
            None,
        )
        if line is not None:
            result[name] = sum(int(line[cols.index(c)]) for c in cpus)
    ts = [
        line.split()
        for line in ticks.splitlines()
        if line.split() and line.split()[0] in {f"cpu{c}" for c in cpus}
    ]
    if len(ts) == len(cpus):
        result["softirq_ticks"] = sum(int(line[7]) for line in ts)
    return result


def resources(path, phase, manifest):
    before, after = [
        json.loads((path / f"{phase}-{time}.json").read_text())
        for time in ("before", "after")
    ]
    result = {}
    ticks = manifest["clock_ticks"]
    nodes = after["processes"]
    base = before["processes"]
    for role in {i["role"] for i in nodes.values()}:
        ids = {idx for idx, info in nodes.items() if info["role"] == role}
        samples = [(cpu_pid(base[i]), cpu_pid(nodes[i])) for i in ids if i in base]
        if len(samples) == len(ids) and all(
            a is not None and b is not None for a, b in samples
        ):
            result[role + "_cpu_seconds"] = sum(b - a for a, b in samples) / ticks
        rss = []
        peaks = []
        fds = []
        for i in ids:
            info = nodes[i]
            m = (
                re.search(r"^VmRSS:\s+(\d+) kB", info["status"], re.M)
                if isinstance(info["status"], str)
                else None
            )
            if m:
                rss.append(int(m[1]))
            h = (
                re.search(r"^VmHWM:\s+(\d+) kB", info["status"], re.M)
                if isinstance(info["status"], str)
                else None
            )
            if h:
                peaks.append(int(h[1]))
            if isinstance(info["fd_count"], int):
                fds.append(info["fd_count"])
        if len(rss) == len(ids):
            result[role + "_rss_sum_kib"] = sum(rss)
        if len(peaks) == len(ids):
            # Sum of lifetime per-process maxima, not a simultaneous physical-memory peak.
            result[role + "_hwm_sum_kib"] = sum(peaks)
        if len(fds) == len(ids):
            result[role + "_fd_sum"] = sum(fds)
    cpus = manifest["process_placement"]["proxy"][: int(manifest["config"]["workers"])]
    x, y = syssoft(before, cpus), syssoft(after, cpus)
    for k in x.keys() & y.keys():
        result["cpu_set_" + k] = y[k] - x[k]
    x, y = prom(path / (phase + "-before.prom")), prom(path / (phase + "-after.prom"))
    for k in x.keys() & y.keys():
        if "_total" in k:
            result[k] = y[k] - x[k]
    sub = result.get("urproxy_operations_submitted_total")
    batches = result.get("urproxy_submission_batches_total")
    if sub is not None and batches:
        result["application_operations_per_submission_batch"] = sub / batches
    return result


def graph(path, data):
    rows = [r for r in data if r["phase"] == "measure" and r["series"] == "compare"]
    arms = sorted({r["arm"] for r in rows})
    w, h = 750, 110 + 42 * len(arms)
    lines = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" role="img"><title>Valid application completions per second, all measured rounds</title><rect width="100%" height="100%" fill="white"/>',
        '<g font-family="sans-serif" fill="#172b4d"><text x="15" y="24" font-size="18">Validated responses/s · each dot is one round</text>',
    ]
    xmax = max([float(r["valid_rps"]) for r in rows] + [1])
    left, right = 225, 710
    for i, a in enumerate(arms):
        y = 58 + i * 42
        vals = [r["valid_rps"] for r in rows if r["arm"] == a]
        lines.append(
            f'<text x="15" y="{y + 5}">{html.escape(a)}</text><path d="M{left} {y} H{right}" stroke="#d4dde5"/>'
        )
        for j, v in enumerate(vals):
            lines.append(
                f'<circle cx="{left + (right - left) * v / xmax:.2f}" cy="{y + (j % 3 - 1) * 3}" r="3" fill="#136b69"><title>{v:.2f} valid/s</title></circle>'
            )
    lines.append(
        f'<text x="{left}" y="{h - 20}">0</text><text x="{right}" y="{h - 20}" text-anchor="end">{xmax:.0f} valid/s</text></g></svg>'
    )
    path.write_text("\n".join(lines) + "\n")


def rebuild(out):
    manifest = json.loads((out / "manifest.json").read_text())
    cfg = manifest["config"]
    duration = int(cfg["seconds"])
    rounds = int(cfg["rounds"])
    seed = int(cfg["seed"])
    rows = []
    counters = []
    schedule = json.loads((out / "schedule.json").read_text())
    seen = []
    actual_phases = []
    with (out / "timings.csv").open() as f:
        for row in csv.DictReader(f):
            path = out / row["path"]
            actual = json.loads((path / "fixture.json").read_text())
            from phase3_fixture import ARMS

            name = row["arm"].split(":")[0]
            expected = ARMS[name][2] if name in ARMS else name
            if actual["arm"] != row["arm"] or actual["selected"] != expected:
                raise ValueError("actual backend does not match scheduled arm")
            phase = row["phase"]
            r = int(row["round"])
            arm = row["arm"]
            s = int(row["seconds"])
            actual_phases.append(([row["series"], r, row["side"], arm], phase, s))
            if float(row["wall_s"]) + 0.15 < s:
                raise ValueError("wall time shorter than scheduled measurement")
            if phase == "measure":
                seen.append([row["series"], r, row["side"], arm])
            rate = int(row.get("rate") or cfg["rate"])
            summary = (
                wrk(path, phase)
                if cfg["tool"] == "wrk"
                else opensummary(path, phase, s, rate)
            )
            if cfg["tool"] == "wrk" and summary["duration_s"] + 0.15 < s:
                raise ValueError("raw wrk clock shorter than scheduled measurement")
            origins = json.loads((path / (phase + "-origins.json")).read_text())
            cnt = resources(path, phase, manifest)
            rec = (
                row
                | summary
                | dict(
                    connections=int(cfg["connections"]),
                    origin_requests=sum(o["requests"] for o in origins),
                    origin_connections=sum(o["connections"] for o in origins),
                    origin_bad_bodies=sum(o["bad_bodies"] for o in origins),
                )
            )
            rec["valid"] = valid(rec)
            rows.append(rec)
            counters.append(
                {k: row[k] for k in ("path", "series", "round", "arm", "phase")} | cnt
            )
    with (out / "exit-codes.tsv").open() as log:
        exits = dict(csv.reader(log, delimiter="\t"))
    missing = [
        r["path"]
        for r in rows
        if r["phase"] == "measure" and exits.get(r["path"]) != "0"
    ]
    if missing:
        raise ValueError(f"missing successful arm shutdowns: {missing}")
    prescribed = [("warmup", int(cfg["warmup"])), ("measure", int(cfg["seconds"]))]
    if actual_phases != [
        (step, ph, sec) for step in schedule for ph, sec in prescribed if sec
    ]:
        raise ValueError("missing warmup, wrong duration or incomplete pair")
    if seen != schedule:
        raise ValueError("missing, reordered or duplicate planned observations")
    table(out / "summary.csv", rows)
    table(out / "resources.csv", counters)
    graph(out / "throughput.svg", rows)
    measured = [r for r in rows if r["phase"] == "measure"]
    baseline = cfg["baseline"]
    candidates = cfg["arms"].split(",")
    count = int(cfg["rounds"])
    good = all(row["valid"] for row in rows)
    direct = min(r["valid_rps"] for r in measured if r["series"] == "control")
    peak = max(r["valid_rps"] for r in measured if r["series"] != "control")
    headroom = (
        bool(direct >= peak * 1.10)
        if cfg["tool"] == "wrk"
        else bool(
            all(
                (
                    int(r.get("rate") or cfg["rate"]) >= 1.24 * int(cfg["rate"])
                    and r["valid"]
                )
                for r in measured
                if r["series"] == "control"
            )
        )
    )
    evidence = {
        "metric_units": {
            "valid_rps": "larger is better; open loop is valid eventual completions / scheduled time, not capacity",
            "p*_ns": "smaller is better, conditional on success",
        },
        "scope": "one machine/cell only; do not generalize wrk rate ratios to open-loop tails",
        "completed_schedule": True,
        "all_arms_valid": good,
        "direct_min_valid_rps": direct,
        "max_proxy_valid_rps": peak,
        "origin_and_loadgen_control_headroom": headroom,
        "headroom_recipe": "both direct controls >=1.10× max proxy wrk rate or both valid at 1.25× open arrival; not proof of idle CPUs or an isolated network",
        "mode": cfg["mode"],
        "formal_lengths": cfg["mode"] == "formal"
        and duration >= 60
        and int(cfg["warmup"]) >= 20
        and count >= 7,
        "aa": {},
        "comparisons": {},
    }
    controls = {
        (int(r["round"]), r["side"]): r for r in measured if r["series"] == "aa"
    }
    compare = {
        (int(r["round"]), r["arm"]): r for r in measured if r["series"] == "compare"
    }
    for metric in METRICS:

        def calc(pairs):
            ratios = [
                b[metric] / a[metric]
                for a, b in pairs
                if a.get(metric) and b.get(metric)
            ]
            ci = resample(ratios, seed) if len(ratios) == rounds else None
            return {
                "paired_rounds": len(ratios),
                "ratios": ratios,
                "median_ratio": statistics.median(ratios) if ratios else None,
                "bootstrap95": ci,
            }

        aa = calc([(controls[i, "0"], controls[i, "1"]) for i in range(1, count + 1)])
        evidence["aa"][metric] = aa
        aaok = (
            aa["bootstrap95"]
            and 0.95 <= aa["bootstrap95"][0]
            and aa["bootstrap95"][1] <= 1.05
        )
        for c in candidates:
            v = calc(
                [(compare[i, baseline], compare[i, c]) for i in range(1, count + 1)]
            )
            ci = v["bootstrap95"]
            if not evidence["formal_lengths"]:
                verdict = "screen-only"
            elif not good:
                verdict = "invalid workload or missing offers"
            elif not headroom:
                verdict = "headroom not established"
            elif not ci:
                verdict = "insufficient samples or no such metric"
            elif not aaok:
                verdict = "A/A outside stability band"
            elif cfg["tool"] == "vegeta" and metric == "valid_rps":
                verdict = "arrival-limited; compare delivery, not capacity"
            elif ci[0] > 1:
                verdict = "higher"
            elif ci[1] < 1:
                verdict = "lower"
            else:
                verdict = "undetermined"
            evidence["comparisons"].setdefault(c, {})[metric] = v | {
                "qualified_comparison": verdict
            }
    dump(out / "paired.json", evidence)
    if not good and cfg.get("condition", "normal") not in (
        "overload",
        "offered-overload",
    ):
        raise ValueError(
            "invalid normal arm; see summary.csv; no comparative conclusion"
        )
    return evidence


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("out", type=Path)
    rebuild(p.parse_args().out)
