#!/usr/bin/env python3
"""Run only the locally spawned or fixed four-node UrProxy laboratory."""

import argparse
import csv
import datetime as dt
import json
import os
import platform
import random
import re
import subprocess
import sys
import time
from pathlib import Path

from lab import HERE, dump, sha, stats, topology, verify


def record(out, name, code):
    with (out / "exit-codes.tsv").open("a") as f:
        print(name, code, sep="\t", file=f)


def execute(out, name, cmd, *, stdout=None, stdin=None, timeout=120):
    with (
        (out / (stdout or (name + ".log"))).open("wb") as o,
        (out / (name + ".stderr")).open("wb") as e,
    ):
        try:
            p = subprocess.run(
                cmd, stdin=stdin, stdout=o, stderr=e, timeout=timeout, check=False
            )
            rc = p.returncode
        except subprocess.TimeoutExpired:
            rc = 124
        except OSError as exc:
            e.write(str(exc).encode())
            rc = 127
    with (out / "commands.jsonl").open("a") as log:
        print(json.dumps({"step": name, "argv": cmd, "exit_code": rc}), file=log)
    record(out, name, rc)
    if rc:
        raise RuntimeError(f"{name} exited {rc}; see {out}")


def version(cmd):
    try:
        return (
            subprocess.run(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                timeout=10,
                check=False,
            )
            .stdout.decode(errors="replace")
            .strip()
            .splitlines()[0]
        )
    except (OSError, IndexError, subprocess.TimeoutExpired):
        return None


def env(out, opts):
    src = HERE.parent
    pin = json.loads((src / "npins/sources.json").read_text())["pins"]["nixpkgs"]
    files = [
        "bench/scenarios.toml",
        "bench/origin.py",
        "bench/nginx.conf.in",
        "bench/workload.lua",
        "bench/lab.py",
        "bench/run.py",
        "bench/analyze.py",
        "bench/targets.py",
    ]
    cpu = Path("/proc/cpuinfo").read_text()
    versions = {
        c[0]: version(c)
        for c in [
            ["wrk", "--version"],
            ["vegeta", "-version"],
            ["nginx", "-v"],
            ["promtool", "--version"],
            ["rustc", "--version"],
            ["nix", "--version"],
        ]
    }
    revision = version(["git", "-C", str(src), "rev-parse", "--verify", "HEAD"])
    if not revision or not re.fullmatch("[a-f0-9]{40,64}", revision):
        revision = os.environ.get("URPROXY_LAB_REVISION") or "unavailable"
    return {
        "schema": 1,
        "started": dt.datetime.now(dt.UTC).isoformat(),
        "stage": "1D baseline only",
        "formal_result": False,
        "urproxy_arms": "not implemented until phase 2; never substitute nginx",
        "source_store_path": os.environ.get("URPROXY_LAB_SOURCE"),
        "os": platform.platform(),
        "model": re.search(r"model name\s*:\s*(.*)", cpu).group(1)
        if "model name" in cpu
        else "unreported",
        "affinity": sorted(os.sched_getaffinity(0)),
        "kvm_device_visible": Path("/dev/kvm").exists(),
        "revision": revision,
        "nixpkgs_revision": pin["revision"],
        "nixpkgs_nar_hash": pin["hash"],
        "tools": versions,
        "config": {
            k: str(v) if isinstance(v, Path) else v for k, v in vars(opts).items()
        },
        "input_hashes": {p: sha(src / p) for p in files},
    }


def csvrow(path, row):
    new = not path.exists()
    with path.open("a", newline="") as f:
        writer = csv.DictWriter(f, row)
        if new:
            writer.writeheader()
        writer.writerow(row)


def capture_host(out):
    # Annotated snapshots, not measurements attributed to the proxy process.
    host = {}
    for path in (
        "/proc/loadavg",
        "/proc/softirqs",
        "/proc/stat",
        "/proc/interrupts",
        "/proc/sys/kernel/perf_event_paranoid",
        "/sys/devices/system/cpu/online",
        "/sys/devices/system/node/online",
    ):
        try:
            host[path] = Path(path).read_text()
        except OSError as err:
            host[path] = {"unavailable": str(err)}
    for path in sorted(Path("/sys/class/net").glob("*")):
        for name in ("mtu", "speed", "operstate", "queues"):
            try:
                entry = path / name
                host[str(entry)] = (
                    sorted(p.name for p in entry.iterdir())
                    if entry.is_dir()
                    else entry.read_text().strip()
                )
            except OSError as err:
                host[str(entry)] = {"unavailable": str(err)}
    dump(out / "machine.json", host)


def main(args):
    out = args.out.resolve()
    if out == HERE.parent or HERE.parent in out.parents:
        raise ValueError("keep evidence outside the checkout")
    out.mkdir(parents=True, exist_ok=False)
    (out / "exit-codes.tsv").write_text("step\texit_code\n")
    capture_host(out)
    cfg = env(out, args)
    cfg["nginx_config_provenance"] = (
        "foreground process -c generated file"
        if args.topology == "local"
        else "shipped VM unit; generated peer file is a comparison copy"
    )
    dump(out / "manifest.json", cfg)
    try:
        with topology(out, args.topology, args.workers) as (origins, proxy):
            cfg["endpoints"] = {"origins": origins, "nginx": proxy}
            cfg["nginx_file_sha256"] = sha(out / "nginx.conf")
            dump(out / "manifest.json", cfg)
            result = verify(origins, proxy)
            dump(out / "functional.json", result)
            record(out, "functional-oracles", 0)
            (out / "metrics.txt").write_text(
                "# No UrProxy scrape: the phase-1 endpoints are controlled origins and Nginx only.\n"
            )
            if args.mode != "functional":
                run_series(args, out, origins, proxy)
            dump(out / "manifest.json", cfg | {"completed": True})
    except Exception:
        record(out, "run", 1)
        raise
    record(out, "run", 0)


def run_series(a, out, origins, proxy):
    rng = random.Random(a.seed)
    row = 0
    for series, pair in [
        ("control", ["direct-1", "direct-2"]),
        ("aa", ["nginx", "nginx"]),
        ("compare", ["direct", "nginx"]),
    ]:
        for r in range(1, (1 if series == "control" else a.rounds) + 1):
            order = list(enumerate(pair))
            if series != "control" and rng.getrandbits(1):
                order.reverse()
            for arm_index, arm in order:
                addr = (
                    proxy if arm == "nginx" else origins[1 if arm == "direct-2" else 0]
                )
                for phase, seconds in [("warmup", a.warmup), ("measure", a.seconds)]:
                    if not seconds:
                        continue
                    row += 1
                    stem = f"{row:04}-{series}-{r}-{arm_index}-{arm}-{phase}"
                    base = {
                        "step": stem,
                        "series": series,
                        "round": r,
                        "side": arm_index,
                        "arm": arm,
                        "phase": phase,
                        "tool": a.tool,
                        "requested_seconds": seconds,
                    }
                    before = stats(origins)
                    start = time.monotonic()
                    if a.tool == "wrk":
                        closed(a, out, stem, addr, seconds)
                    else:
                        opened(a, out, stem, addr, seconds)
                    csvrow(
                        out / "timings.csv",
                        base | {"wall_seconds": time.monotonic() - start},
                    )
                    after = stats(origins)
                    for i, (b, c) in enumerate(zip(before, after, strict=True)):
                        csvrow(
                            out / "counters.csv",
                            dict(
                                step=stem, origin=i + 1, **{k: c[k] - b[k] for k in c}
                            ),
                        )
    execute(out, "analyze", [sys.executable, str(HERE / "analyze.py"), str(out)])


def closed(a, out, stem, addr, seconds):
    cmd = [
        "wrk",
        "--latency",
        "--timeout",
        "5s",
        "-t",
        str(min(a.threads, a.connections)),
        "-c",
        str(a.connections),
        "-d",
        f"{seconds}s",
        "-s",
        str(HERE / getattr(a, "workload", "workload.lua")),
        f"http://{addr[0]}:{addr[1]}",
        "--",
        a.method,
        str(a.body),
        str(a.reply),
        str(a.head),
        "urproxy.lab",
    ]
    execute(out, stem, cmd, timeout=seconds + 20)


def opened(a, out, stem, addr, seconds):
    targets = out / (stem + ".targets.json")
    dump(
        targets,
        {
            "method": a.method,
            "body": a.body,
            "reply": a.reply,
            "head": a.head,
            "address": f"{addr[0]}:{addr[1]}",
        },
    )
    generator = [sys.executable, str(HERE / "targets.py"), str(targets)]
    with (
        (out / (stem + "-targets.stderr")).open("wb") as errors,
        subprocess.Popen(generator, stdout=subprocess.PIPE, stderr=errors) as source,
    ):
        try:
            execute(
                out,
                stem,
                [
                    "vegeta",
                    "attack",
                    "-format=json",
                    "-lazy",
                    f"-duration={seconds}s",
                    f"-rate={a.rate}/s",
                    "-timeout=5s",
                    "-http2=false",
                    "-keepalive=true",
                    f"-max-workers={a.connections}",
                    f"-workers={min(a.connections, a.threads)}",
                    f"-connections={a.connections}",
                    f"-max-connections={a.connections}",
                    f"-max-body={a.reply}",
                ],
                stdout=stem + ".bin",
                stdin=source.stdout,
                timeout=seconds + 20,
            )
        finally:
            source.stdout.close()
            code = source.wait(timeout=5)
            record(out, stem + "-targets", code)
        if code:
            raise RuntimeError(f"{stem}: target generator exited {code}")
    execute(
        out,
        stem + "-encode",
        ["vegeta", "encode", "-to", "json", str(out / (stem + ".bin"))],
        stdout=stem + ".jsonl",
        timeout=max(120, seconds * 4),
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode", choices=["functional", "smoke", "baseline"])
    p.add_argument(
        "--out",
        type=Path,
        required=True,
        help="new evidence directory (must not exist)",
    )
    p.add_argument("--topology", choices=["local", "vlan"], default="local")
    p.add_argument("--workers", type=int, choices=[1, 4], default=1)
    p.add_argument("--tool", choices=["wrk", "vegeta"], default="wrk")
    p.add_argument("--connections", type=int, choices=[1, 16, 128, 512], default=1)
    p.add_argument("--threads", type=int, choices=[1, 2, 4], default=1)
    p.add_argument("--method", choices=["GET", "POST"], default="GET")
    p.add_argument("--head", type=int, choices=[256, 2048], default=256)
    p.add_argument("--reply", type=int, choices=[64, 4096, 262144], default=64)
    p.add_argument("--body", type=int, choices=[0, 1024, 65536], default=0)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--rate", type=int, default=16)
    a = p.parse_args()
    if (
        (a.method == "GET" and a.body)
        or (a.method == "POST" and (not a.body or a.reply != 64))
        or not 1 <= a.rate <= 100000
    ):
        p.error("unsupported frozen workload or arrival rate")
    if a.topology == "vlan" and a.workers != 1:
        p.error(
            "shipped VM uses one Nginx worker; change both manifests before testing four"
        )
    a.rounds, a.warmup, a.seconds = (7, 20, 60) if a.mode == "baseline" else (1, 0, 1)
    main(a)
