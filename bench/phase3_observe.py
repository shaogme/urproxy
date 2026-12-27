#!/usr/bin/env python3
"""Auxiliary traced chambers. Never feed these rates or conditional instrumented counts into paired timing."""

import argparse
import contextlib
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import time
from lab import HERE, dump, sha
from run import record
from analyze import wrk
from phase3 import snapshot
from phase3_fixture import cpu_roles, fixture
from phase3_report import resources


def stop_observer(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGINT)
    try:
        return proc.wait(timeout=3)
    except subprocess.TimeoutExpired:
        proc.kill()
        return proc.wait()


def instrumented(a, p, arm, roles):
    # A fresh process is started for each tracing flavor. Other untrusted programs never attach to the workstation.
    report = {
        "arm": arm,
        "kind": a.kind,
        "target_sha256": sha(a.binary),
        "primary_timing": False,
        "hardware_scope": "userspace target TIDs only, no kernel or IRQ cost",
    }
    with contextlib.ExitStack() as st:
        origins, addr, admin, procs = st.enter_context(fixture(p, a, arm, roles))
        if a.kind == "perf":
            listing = snapshot(procs)["processes"]
            pids = [k for k, x in listing.items() if x["role"] in ("nginx", "urproxyd")]
            tids = sorted(
                {t.name for pid in pids for t in Path(f"/proc/{pid}/task").iterdir()}
            )
            perf = shutil.which("perf")
            vmstat = shutil.which("vmstat")
            measure = []
            for name, cmd in [
                (
                    "pmu",
                    [
                        perf,
                        "stat",
                        "-x",
                        ";",
                        "--no-big-num",
                        "-e",
                        "cycles:u,instructions:u",
                        "-t",
                        ",".join(tids),
                    ]
                    if perf
                    else None,
                ),
                ("vmstat", [vmstat, "-w", "-n", "1"] if vmstat else None),
            ]:
                if not cmd:
                    report[name] = {"available": False, "reason": "tool not installed"}
                    continue
                output = st.enter_context((p / (name + ".txt")).open("wb"))
                obs = subprocess.Popen(cmd, stdout=output, stderr=subprocess.STDOUT)
                measure.append((name, obs))
                st.callback(stop_observer, obs)
                report[name] = {"argv": cmd}
            time.sleep(0.15)
        from run import closed
        from lab import stats
        from phase3_fixture import admin_request

        before = stats(origins)
        dump(p / "measure-before.json", snapshot(procs))
        if admin:
            (p / "measure-before.prom").write_bytes(admin_request(admin, "/metrics")[2])
        prev = os.sched_getaffinity(0)
        os.sched_setaffinity(0, roles["client"])
        try:
            closed(a, p, "measure", addr, a.seconds)
        finally:
            os.sched_setaffinity(0, prev)
        if admin:
            (p / "measure-after.prom").write_bytes(admin_request(admin, "/metrics")[2])
        dump(p / "measure-after.json", snapshot(procs))
        after = stats(origins)
        report["origins_delta"] = [
            {k: y[k] - x[k] for k in x} for x, y in zip(before, after, strict=True)
        ]
        if a.kind == "perf":
            for name, obs in measure:
                rc = stop_observer(obs)
                record(p, name + "-exit", rc)
                report[name]["exit_code"] = rc
                text = (p / (name + ".txt")).read_text()
                report[name]["available"] = (
                    bool(
                        re.search(r"^\d+(?:\.\d+)?;[^;]*;cycles:u;", text, re.M)
                        and re.search(
                            r"^\d+(?:\.\d+)?;[^;]*;instructions:u;", text, re.M
                        )
                    )
                    if name == "pmu"
                    else bool(re.search(r"^\s*\d+\s+\d+\s+", text, re.M))
                )
        report.update(wrk(p, "measure"))
        report["resources"] = resources(
            p,
            "measure",
            {
                "clock_ticks": os.sysconf("SC_CLK_TCK"),
                "config": {"workers": a.workers},
                "process_placement": roles,
            },
        )
    if a.kind == "strace":
        end = time.monotonic() + 3
        while time.monotonic() < end:
            if (p / "strace.txt").exists() and "total" in (
                p / "strace.txt"
            ).read_text():
                break
            time.sleep(0.04)
        trace = (p / "strace.txt").read_text()
        total = re.search(
            r"^\s*100\.00\s+[\d.]+\s+\d+\s+(\d+).*\btotal\s*$", trace, re.M
        )
        if not total:
            raise ValueError("missing complete strace summary")
        report["traced_syscalls_lifetime"] = int(total[1])
        report["syscalls_per_verified_request_including_startup"] = int(total[1]) / (
            8 + report["success"]
        )
        calls = re.search(
            r"^\s*[\d.]+\s+[\d.]+\s+\d+\s+(\d+).*\bio_uring_enter\s*$", trace, re.M
        )
        report["io_uring_enter_syscalls"] = int(calls[1]) if calls else 0
    if a.kind == "ring-counts":
        leases = [
            dict(
                blocks=int(n),
                bytes_each=int(b),
                provided=flag == "true",
                max_user_leases=int(h),
                live_at_drop=int(rest),
            )
            for n, b, flag, h, rest in re.findall(
                r"lease_evidence blocks=(\d+) bytes_each=(\d+) provided=(true|false) high_water=(\d+) live_at_drop=(\d+)",
                (p / "urproxyd.log").read_text(),
            )
        ]
        if (
            not leases
            or not max(x["max_user_leases"] for x in leases)
            or any(
                x["live_at_drop"] or x["max_user_leases"] > x["blocks"] for x in leases
            )
        ):
            raise ValueError(
                "missing/incorrect buffer pool ownership audit, or shutdown left app leases"
            )
        report["app_buffer_pools"] = leases
    if arm in ("pool", "provided") and a.kind == "ring-counts":
        rows = [
            list(map(int, r))
            for r in re.findall(
                r"ring_evidence pushed_sqe=(\d+) reaped_cqe=(\d+) nonempty_reaps=(\d+) largest_reap=(\d+)",
                (p / "urproxyd.log").read_text(),
            )
        ]
        report["ring_audits"] = rows
        if not rows or not sum(r[0] for r in rows) or any(r[0] != r[1] for r in rows):
            raise ValueError(
                "missing audit or drained lifetime SQE != final CQE; wrong binary?"
            )
        sums = list(map(sum, zip(*rows)))
        report["actual_rings"] = {
            "sqes_pushed": sums[0],
            "terminal_cqes_reaped": sums[1],
            "mean_nonempty_reap": sums[1] / sums[2],
            "largest_reap": max(r[3] for r in rows),
            "scope": "from driver construction after self-test NOP to drained shutdown, not the timed steady window",
        }
    dump(p / "observation.json", report)
    if report["success"] == 0 or any(
        report[k]
        for k in (
            "timeouts",
            "nonvalid_http",
            "connect_errors",
            "read_errors",
            "write_errors",
        )
    ):
        raise ValueError("invalid observation workload")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument("--kind", choices=["perf", "strace", "ring-counts"], required=True)
    p.add_argument("--seconds", type=int, choices=range(1, 21), default=3)
    a = p.parse_args()
    a.binary = a.binary.resolve()
    a.out = a.out.resolve()
    if a.out == HERE.parent or HERE.parent in a.out.parents:
        raise ValueError("out must be outside checkout")
    a.workers = 1
    a.connections = 16
    a.threads = 2
    a.head = 256
    a.body = 0
    a.reply = 64
    a.method = "GET"
    a.trace = a.kind == "strace"
    a.condition = "normal"
    a.out.mkdir(parents=True, exist_ok=False)
    roles = cpu_roles()
    for arm in (
        ("epoll", "pool", "provided")
        if a.kind == "ring-counts"
        else ("epoll", "pool", "provided", "nginx")
    ):
        dest = a.out / arm
        dest.mkdir()
        try:
            instrumented(a, dest, arm, roles)
        except BaseException:
            record(a.out, arm, 1)
            raise
        record(a.out, arm, 0)
