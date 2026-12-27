"""Strict backends in a private local lab; every arm starts with fresh processes."""

import contextlib
import http.client
import json
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import sys
import time
from lab import HERE, ask, available, dump, nginx_config, stats
from run import record

ARMS = {
    "epoll": ("epoll", "pool", "Epoll"),
    "pool": ("uring", "pool", "Ring(Pool)"),
    "provided": ("uring", "provided", "Ring(Provided)"),
}


def cpu_roles():
    # /sys isn't always mounted inside a benchmark harness. Never treat siblings as separate cores.
    topology = {}
    allowed = os.sched_getaffinity(0)
    for paragraph in Path("/proc/cpuinfo").read_text().split("\n\n"):
        info = dict(
            tuple(s.strip() for s in line.split(":", 1))
            for line in paragraph.splitlines()
            if ":" in line
        )
        if (
            "processor" in info
            and int(info["processor"]) in allowed
            and {"physical id", "core id"} <= info.keys()
        ):
            topology.setdefault(
                (info["physical id"], info["core id"]), int(info["processor"])
            )
    cpus = sorted(topology.values())
    if len(cpus) < 8:
        raise RuntimeError(
            "eight distinct visible physical cores required; cannot verify isolation"
        )
    return {
        "proxy": cpus[0:4],
        "origin1": [cpus[4]],
        "origin2": [cpus[5]],
        "client": cpus[6:],
    }


def ns_command(role):
    if "URPROXY_PHASE3_NS" not in os.environ:
        return []
    ids = json.loads(os.environ["URPROXY_PHASE3_NS"])
    ident = ids[role if role in ("origin1", "origin2", "client") else "proxy"]
    if type(ident) is not int or ident < 1:
        raise ValueError("invalid namespace holder")
    return ["nsenter", f"--net=/proc/{ident}/ns/net", "--"]


def admin_request(addr, path):
    if not ns_command("proxy"):
        return ask(addr, path)
    subprocess_cmd = [
        sys.executable,
        "-c",
        'import http.client,sys; c=http.client.HTTPConnection("127.0.0.1",int(sys.argv[1]),timeout=2);c.request("GET",sys.argv[2]);r=c.getresponse();print(r.status,flush=True);sys.stdout.buffer.write(r.read())',
        str(addr[1]),
        path,
    ]
    data = subprocess.check_output(
        ns_command("proxy") + subprocess_cmd, stderr=subprocess.DEVNULL, timeout=3
    )
    code, _, body = data.partition(b"\n")
    return int(code), None, body


def launch(stack, path, role, cpus, cmd, graceful=True):
    cmd = (
        ns_command("client" if role == "slow" else role)
        + ["taskset", "-c", ",".join(map(str, cpus))]
        + list(map(str, cmd))
    )
    with (path / "commands.jsonl").open("a") as f:
        f.write(json.dumps({"role": role, "argv": cmd}) + "\n")
    output = stack.enter_context((path / f"{role}.log").open("wb"))
    proc = subprocess.Popen(cmd, stdout=output, stderr=subprocess.STDOUT)

    def stop():
        already = proc.poll() is not None
        if not already:
            proc.send_signal(signal.SIGQUIT if role == "nginx" else signal.SIGTERM)
        try:
            rc = proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
            rc = proc.wait()
        record(path, role + "-exit", rc)
        if already or (rc != 0 if graceful else rc != -signal.SIGTERM):
            raise RuntimeError(f"{role} unexpected exit {rc}; see {path}")

    stack.callback(stop)
    return proc


def ports(n):
    with contextlib.ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(n)]
        for s in sockets:
            s.bind(("127.0.0.1", 0))
        return [s.getsockname()[1] for s in sockets]


def capacity(workers, connections):
    # All clients can land on a single SO_REUSEPORT listener, even with four workers.
    clients = max(16, connections)
    reserve = 16
    high = 4
    blocks = 1 << ((reserve + clients * 2 * high) - 1).bit_length()
    ops = 1 << ((4 * clients + 1 + 32) - 1).bit_length()
    payload = workers * (blocks * 16384 + (2 * clients + 1) * 16384)
    return clients, blocks, ops, payload


def make_config(p, a, arm, endpoints, proxy, admin):
    mode, buf, actual = ARMS[arm.split(":")[0]]
    clients, blocks, ops, budget = capacity(
        a.workers, a.connections + (getattr(a, "condition", "normal") == "slow-reader")
    )
    text = (HERE.parent / "examples/urproxy.toml").read_text()
    subs = {
        ":8080": f":{proxy}",
        ":9900": f":{admin}",
        ":8081": f":{endpoints[0][1]}",
        ":8082": f":{endpoints[1][1]}",
        "workers = 1": f"workers = {a.workers}",
        'mode = "auto"': f'mode = "{mode}"',
        'buffers = "auto"': f'buffers = "{buf}"',
        "clients_per_worker = 512": f"clients_per_worker = {clients}",
        "upstreams_per_worker = 512": f"upstreams_per_worker = {max(64, clients)}",
        "blocks = 1024": f"blocks = {blocks}",
        "op_slots = 4096": f"op_slots = {ops}",
        "active_per_node = 256": f"active_per_node = {max(256, clients)}",
        "payload_budget_bytes = 33554432": f"payload_budget_bytes = {budget}",
    }
    variant = arm.partition(":")[2]
    if variant == "batch64":
        subs["batch = 32"] = "batch = 64"
    if variant == "no-upstream-keepalive":
        subs["pool_requests = 1000"] = "pool_requests = 1"
    if variant in ("least-connections", "consistent-hash"):
        subs['algorithm = "round-robin"'] = f'algorithm = "{variant}"'
    for src, dst in subs.items():
        if src not in text:
            raise ValueError(src)
        text = text.replace(src, dst)
    if ns_command("proxy"):
        text = text.replace(f"127.0.0.1:{proxy}", f"10.79.0.10:{proxy}")
        text = text.replace(
            f"127.0.0.1:{endpoints[0][1]}", f"10.79.0.11:{endpoints[0][1]}", 1
        ).replace(f"127.0.0.1:{endpoints[1][1]}", f"10.79.0.12:{endpoints[1][1]}", 1)
    (p / "server.toml").write_text(text)
    dump(
        p / "limits.json",
        dict(
            admitted_per_worker=clients,
            blocks=blocks,
            op_slots=ops,
            payload_bytes_all_workers=budget,
            workers=a.workers,
        ),
    )
    return actual


def proof(addr, origins, expect_both, keep_up):
    before = stats(origins)
    conn = http.client.HTTPConnection(*addr, timeout=3)
    s = None
    try:
        for i, method in enumerate(("GET", "POST", "HEAD", "GET") * 2):
            key = f"{i:08x}"
            rc, h, b = ask(
                addr,
                f"/lab/{key}/64",
                method,
                b"p" * 1024 if method == "POST" else None,
                conn,
            )
            if (rc, h.get("Content-Length"), h.get("X-Lab-Seq"), b) != (
                200,
                "64",
                key,
                b"" if method == "HEAD" else key.encode() + b"x" * 56,
            ):
                raise ValueError(f"{addr}: invalid {method} oracle")
            if not conn.sock or (s and s is not conn.sock):
                raise ValueError("downstream reuse not observed")
            s = conn.sock
    finally:
        conn.close()
    after = stats(origins)
    counts = [{k: y[k] - x[k] for k in x} for x, y in zip(before, after, strict=True)]
    total = lambda key: sum(row[key] for row in counts)
    if (
        total("requests") != 8
        or total("bad_bodies")
        or (keep_up and total("connections") >= 8)
        or (not keep_up and total("connections") != 8)
    ):
        raise ValueError(f"origin counters disagree with oracle: {counts}")
    if expect_both and not all(row["requests"] for row in counts):
        raise ValueError("RR missed an origin")
    return counts


@contextlib.contextmanager
def fixture(path, a, arm, cpus):
    p1, p2, p3, p4 = ports(4)
    origins = [("127.0.0.1", p1), ("127.0.0.1", p2)]
    addr = ("127.0.0.1", p3)
    admin = ("127.0.0.1", p4)
    ns = bool(ns_command("proxy"))
    if ns:
        origins = [("10.79.0.11", 18081), ("10.79.0.12", 18081)]
        addr = ("10.79.0.10", 18080)
        admin = ("127.0.0.1", 19900)
        p3 = 18080
        p4 = 19900
    with contextlib.ExitStack() as st:
        procs = {}
        for i, (ip, port) in enumerate(origins, 1):
            key = f"origin{i}"
            procs[key] = launch(
                st,
                path,
                key,
                cpus[key],
                [
                    sys.executable,
                    HERE
                    / (
                        "phase3_origin.py"
                        if getattr(a, "condition", "normal")
                        in ("slow-reader", "overload")
                        else "origin.py"
                    ),
                    "--port",
                    port,
                    "--bind",
                    ip,
                    *(
                        ["--delay-ms", "0"]
                        if getattr(a, "condition", "normal") == "slow-reader"
                        else []
                    ),
                ],
                False,
            )
            available(origins[i - 1])
            if procs[key].poll() is not None:
                raise RuntimeError("origin died")
        tracer = (
            ["strace", "-D", "-qq", "-f", "-c", "-o", str(path / "strace.txt"), "--"]
            if getattr(a, "trace", False)
            else []
        )
        if arm.startswith("direct"):
            addr = origins[int(arm[-1]) - 1]
            admin = None
            selected = arm
        elif arm == "nginx":
            conf = path / "nginx.conf"
            conf.write_text(
                ("user root root;\n" if ns else "")
                + nginx_config(origins, addr, a.workers).replace(
                    "max_conns=256", f"max_conns={max(256, a.connections)}"
                )
            )
            if getattr(a, "condition", "normal") == "slow-reader":
                conf.write_text(
                    conf.read_text().replace("location /lab/ {", "location / {")
                )
            procs["nginx"] = launch(
                st,
                path,
                "nginx",
                cpus["proxy"][: a.workers],
                tracer + ["nginx", "-p", path, "-c", conf, "-g", "daemon off;"],
            )
            available(addr)
            admin = None
            selected = "nginx"
        else:
            selected = make_config(path, a, arm, origins, p3, p4)
            proc = launch(
                st,
                path,
                "urproxyd",
                cpus["proxy"][: a.workers],
                tracer + [a.binary, "--serve", path / "server.toml"],
            )
            procs["urproxyd"] = proc
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline and proc.poll() is None:
                try:
                    lines = re.findall(
                        r"worker=(\d+) actual=(\S+)",
                        (path / "urproxyd.log").read_text(),
                    )
                    if (
                        len(lines) == a.workers
                        and {mode for _, mode in lines} == {selected}
                        and len(set(i for i, _ in lines)) == a.workers
                        and admin_request(admin, "/ready")[0] == 200
                    ):
                        break
                except (OSError, subprocess.SubprocessError):
                    pass
                time.sleep(0.02)
            else:
                raise RuntimeError(
                    f"forced backend {selected} not ready: {path}/urproxyd.log"
                )
        counts = proof(
            addr,
            origins,
            arm in ("nginx", *ARMS, "pool:batch64", "pool:no-upstream-keepalive"),
            "no-upstream-keepalive" not in arm,
        )
        if "no-downstream-keepalive" in arm:
            for i in range(3):
                with contextlib.closing(
                    http.client.HTTPConnection(*addr, timeout=3)
                ) as conn:
                    token = f"{i:08x}"
                    conn.request(
                        "GET", f"/lab/{token}/64", headers={"Connection": "close"}
                    )
                    res = conn.getresponse()
                    if res.read() != token.encode() + b"x" * 56 or not res.will_close:
                        raise ValueError(
                            "close request did not complete a non-reusable downstream response"
                        )
        dump(
            path / "fixture.json",
            {
                "selected": selected,
                "arm": arm,
                "endpoint": addr,
                "origins": origins,
                "cpu_roles": cpus,
                "preflight_requests": counts,
            },
        )
        if getattr(a, "condition", "normal") == "slow-reader":
            procs["slow"] = launch(
                st,
                path,
                "slow",
                cpus["client"],
                [
                    sys.executable,
                    HERE / "phase3_slow.py",
                    "--port",
                    addr[1],
                    "--host",
                    addr[0],
                ],
            )
        yield origins, addr, admin, procs
