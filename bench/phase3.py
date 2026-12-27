#!/usr/bin/env python3
"""Stage 3: one reproducible closed/private HTTP experiment cell, never a user-specified target."""

import argparse
import datetime as dt
import json
import os
from pathlib import Path
import random
import resource
import shutil
import subprocess
import time
import tomllib
from lab import HERE, dump, sha, stats
from run import capture_host, closed, csvrow, env, record
from phase3_fixture import admin_request, cpu_roles, fixture

BASES = ("epoll", "pool", "provided", "nginx")
VARIANTS = (
    "pool:batch64",
    "pool:no-upstream-keepalive",
    "pool:least-connections",
    "pool:consistent-hash",
    "pool:no-downstream-keepalive",
)


def plan(mode, candidates, rounds, seed, baseline):
    # Control arms always precede independent randomized crossover blocks. Never omit an inconvenient arm.
    yield "control", 0, "0", "direct1"
    yield "control", 0, "1", "direct2"
    rng = random.Random(seed)
    for r in range(1, rounds + 1):
        sides = [0, 1]
        rng.shuffle(sides)
        for side in sides:
            yield "aa", r, str(side), baseline
    order = list(range(rounds))
    rng.shuffle(order)
    for r in range(1, rounds + 1):
        vals = list(candidates)
        rng.shuffle(vals)
        # Shared reference within each randomized block, approximate 50:50 baseline-first/last for *every* candidate.
        arms = [baseline, *vals] if order[r - 1] % 2 == 0 else [*vals, baseline]
        for arm in arms:
            yield "compare", r, "0" if arm == baseline else "1", arm


def read_snap(path):
    try:
        return Path(path).read_text()
    except OSError as e:
        return {"unavailable": str(e)}


def snapshot(procs):
    # Scope RSS and FD to the eligible processes; do not count parent and child CPU twice.
    out = {k: read_snap("/proc/" + k) for k in ("softirqs", "stat", "loadavg")}
    out["processes"] = {}
    for role, p in procs.items():
        children = read_snap(f"/proc/{p.pid}/task/{p.pid}/children")
        ids = [
            p.pid,
            *([int(n) for n in children.split()] if isinstance(children, str) else []),
        ]
        for pid in ids:
            scope = f"/proc/{pid}"
            proc = {
                "role": role,
                "stat": read_snap(scope + "/stat"),
                "status": read_snap(scope + "/status"),
            }
            try:
                proc["fd_count"] = len(list(Path(scope, "fd").iterdir()))
            except OSError as e:
                proc["fd_count"] = {"unavailable": str(e)}
            out["processes"][str(pid)] = proc
    return out


def one(a, path, arm, series, r, side, cpus):
    path.mkdir()
    (path / "exit-codes.tsv").write_text("step\texit_code\n")
    with fixture(path, a, arm, cpus) as (origins, addr, admin, procs):
        for phase, duration in (("warmup", a.warmup), ("measure", a.seconds)):
            if not duration:
                continue
            before = stats(origins)
            dump(path / (phase + "-before.json"), snapshot(procs))
            if admin:
                (path / (phase + "-before.prom")).write_bytes(
                    admin_request(admin, "/metrics")[2]
                )
            usage = resource.getrusage(resource.RUSAGE_CHILDREN)
            start = time.monotonic()
            prev = os.sched_getaffinity(0)
            os.sched_setaffinity(0, cpus["client"])
            try:
                if a.tool == "wrk":
                    a.workload = (
                        "workload-close.lua"
                        if "no-downstream-keepalive" in arm
                        else "workload.lua"
                    )
                    closed(a, path, phase, addr, duration)
                else:
                    from phase3_stream import attack

                    attack(
                        a,
                        path,
                        phase,
                        addr,
                        duration,
                        keepalive="no-downstream-keepalive" not in arm,
                    )
            finally:
                os.sched_setaffinity(0, prev)
            wall = time.monotonic() - start
            done = resource.getrusage(resource.RUSAGE_CHILDREN)
            if admin:
                (path / (phase + "-after.prom")).write_bytes(
                    admin_request(admin, "/metrics")[2]
                )
            dump(path / (phase + "-after.json"), snapshot(procs))
            after = stats(origins)
            dump(
                path / (phase + "-origins.json"),
                [
                    {k: y[k] - x[k] for k in x}
                    for x, y in zip(before, after, strict=True)
                ],
            )
            csvrow(
                a.out / "timings.csv",
                {
                    "path": path.name,
                    "series": series,
                    "round": r,
                    "side": side,
                    "arm": arm,
                    "phase": phase,
                    "seconds": duration,
                    "wall_s": wall,
                    "rate": a.rate,
                    "loadgen_cpu_s": done.ru_utime
                    + done.ru_stime
                    - usage.ru_utime
                    - usage.ru_stime,
                },
            )
        if admin and getattr(a, "condition", "normal") != "slow-reader":
            for _ in range(100):
                m = admin_request(admin, "/metrics")[2]
                if (
                    b"urproxy_active_connections 0\n" in m
                    and b"urproxy_active_upstreams 0\n" in m
                ):
                    break
                time.sleep(0.025)
            else:
                raise ValueError("resource did not return to idle")
            (path / "cooldown.prom").write_bytes(m)


def main(a):
    a.out = a.out.resolve()
    a.binary = a.binary.resolve()
    if a.out == HERE.parent or HERE.parent in a.out.parents:
        raise ValueError("raw evidence must be outside checkout")
    if not a.binary.is_file():
        raise ValueError(f"missing {a.binary}")
    candidates = a.arms.split(",")
    valid = set(BASES + VARIANTS) - {a.baseline}
    if (
        not candidates
        or len(candidates) != len(set(candidates))
        or set(candidates) - valid
    ):
        raise ValueError("invalid/duplicate candidate arm")
    if (
        a.method == "POST"
        and (a.body not in (1024, 65536) or a.reply != 64)
        or a.method == "GET"
        and a.body
    ):
        raise ValueError("invalid workload")
    profile = tomllib.loads((HERE / "scenarios.toml").read_text())["timing"]
    a.warmup, a.seconds, a.rounds = (
        (
            profile["warmup_seconds"],
            profile["measure_seconds"],
            profile["minimum_paired_rounds"],
        )
        if a.mode == "formal"
        else (0, 1, 1)
    )
    a.out.mkdir(parents=True, exist_ok=False)
    cpus = cpu_roles()
    capture_host(a.out)
    cfg = env(a.out, a)
    cfg.pop("urproxy_arms")
    cfg.update(
        stage="3",
        formal_result=False,
        topology="native Linux shared host loopback, distinct physical cores (not KVM or physical network)",
        process_placement=cpus,
        binary_sha256=sha(a.binary),
        bench_sha256={
            str(p.relative_to(HERE)): sha(p)
            for p in HERE.glob("*")
            if p.suffix in (".py", ".lua", ".toml", ".in")
        },
        source_status=subprocess.check_output(
            ["git", "-C", str(HERE.parent), "status", "--short"], text=True
        ),
        clock_ticks=os.sysconf("SC_CLK_TCK"),
        backend_claim="requires every expected worker log and readiness",
        config_hashes="one server.toml/nginx.conf and fixture.json per arm",
        build_and_tool_paths={
            name: shutil.which(name)
            for name in (
                "vegeta",
                "wrk",
                "nginx",
                "perf",
                "strace",
                "vmstat",
                "promtool",
                "rustc",
                "cargo",
            )
        },
    )
    if os.environ.get("URPROXY_PHASE3_NS"):
        cfg["topology"] = (
            "four isolated network namespaces on one native host, veth and private bridge, distinct physical cores; not KVM/physical NIC"
        )
        dump(a.out / "fabric.json", json.loads(os.environ["URPROXY_PHASE3_FABRIC"]))
    dump(a.out / "manifest.json", cfg)
    (a.out / "exit-codes.tsv").write_text("step\texit_code\n")
    lst = list(plan(a.mode, candidates, a.rounds, a.seed, a.baseline))
    dump(a.out / "schedule.json", lst)
    try:
        for i, (series, r, side, arm) in enumerate(lst):
            name = f"{i:03}-{series}-{r}-{side}-{arm.replace(':', '-')}"
            print(dt.datetime.now(dt.UTC).isoformat(), name, flush=True)
            try:
                # Open-loop headroom controls offer 25% more than the scheduled proxy rate.
                from copy import copy

                lane = copy(a)
                if series == "control" and a.tool == "vegeta":
                    lane.rate = (5 * a.rate + 3) // 4
                one(lane, a.out / name, arm, series, r, side, cpus)
            except BaseException:
                record(a.out, name, 1)
                raise
            record(a.out, name, 0)
        from phase3_report import rebuild

        rebuild(a.out)
        record(a.out, "analyze", 0)
    except BaseException:
        record(a.out, "run", 1)
        raise
    record(a.out, "run", 0)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode", choices=["smoke", "formal"])
    p.add_argument("--out", required=True, type=Path)
    p.add_argument(
        "--binary", type=Path, default=HERE.parent / "target/release/urproxyd"
    )
    p.add_argument("--workers", type=int, choices=[1, 4], default=1)
    p.add_argument("--tool", choices=["wrk", "vegeta"], default="wrk")
    p.add_argument("--connections", type=int, choices=[1, 16, 128, 512], default=1)
    p.add_argument("--threads", type=int, choices=[1, 2, 4], default=2)
    p.add_argument("--method", choices=["GET", "POST"], default="GET")
    p.add_argument("--head", type=int, choices=[256, 2048], default=256)
    p.add_argument("--reply", type=int, choices=[64, 4096, 262144], default=64)
    p.add_argument("--body", type=int, choices=[0, 1024, 65536], default=0)
    p.add_argument(
        "--rate", type=int, choices=range(1, 100001), metavar="1..100000", default=2000
    )
    p.add_argument("--arms", default="pool,provided,nginx")
    p.add_argument("--baseline", choices=["epoll", "pool", "nginx"], default="epoll")
    p.add_argument(
        "--condition",
        choices=["normal", "slow-reader", "overload", "offered-overload"],
        default="normal",
    )
    p.add_argument("--seed", type=int, default=1)
    main(p.parse_args())
