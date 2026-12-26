"""Only loopback or the test's fixed private VLAN is addressable; no external target option."""

import contextlib
import hashlib
import http.client
import json
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent


def dump(path, obj):
    path.write_text(json.dumps(obj, sort_keys=True, indent=2) + "\n")


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def ask(address, path, method="GET", body=None, connection=None):
    conn = connection or http.client.HTTPConnection(*address, timeout=4)
    try:
        conn.request(method, path, body=body)
        response = conn.getresponse()
        data = response.read()
        return response.status, response.headers, data
    finally:
        if connection is None:
            conn.close()


def stats(origins):
    return [json.loads(ask(addr, "/stats")[2]) for addr in origins]


def available(endpoint):
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(endpoint, timeout=0.3):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"{endpoint} did not start")


def nginx_config(origins, proxy, workers):
    conf = (HERE / "nginx.conf.in").read_text()
    for name, value in zip(
        ("ORIGIN1", "ORIGIN2", "LISTEN"), (*origins, proxy), strict=True
    ):
        conf = conf.replace(f"@{name}@", f"{value[0]}:{value[1]}")
    return conf.replace("@WORKERS@", str(workers))


@contextlib.contextmanager
def child(command, log):
    with open(log, "ab") as output:
        proc = subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT)
        try:
            yield proc
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


@contextlib.contextmanager
def topology(out, kind, workers):
    if kind == "vlan":
        origins = [("10.79.0.11", 18081), ("10.79.0.12", 18081)]
        proxy = ("10.79.0.10", 18080)
        (out / "nginx.conf").write_text(nginx_config(origins, proxy, workers))
        yield origins, proxy
        return
    with contextlib.ExitStack() as stack:
        ports = []
        with contextlib.ExitStack() as reserve:
            for _ in range(3):
                sock = reserve.enter_context(socket.socket())
                sock.bind(("127.0.0.1", 0))
                ports.append(sock.getsockname()[1])
        origins = [("127.0.0.1", p) for p in ports[:2]]
        proxy = ("127.0.0.1", ports[2])
        for i, addr in enumerate(origins):
            p = stack.enter_context(
                child(
                    [sys.executable, str(HERE / "origin.py"), "--port", str(addr[1])],
                    out / f"origin{i}.log",
                )
            )
            available(addr)
            if p.poll() is not None:
                raise RuntimeError("origin terminated at startup")
        conf = out / "nginx.conf"
        conf.write_text(nginx_config(origins, proxy, workers))
        prefix = stack.enter_context(tempfile.TemporaryDirectory())
        proc = stack.enter_context(
            child(
                ["nginx", "-p", prefix, "-c", str(conf), "-g", "daemon off;"],
                out / "nginx.log",
            )
        )
        available(proxy)
        if proc.poll() is not None:
            raise RuntimeError("NGINX terminated at startup")
        yield origins, proxy


def verify(origins, proxy):
    probes = []
    for name, addr in [
        ("direct-1", origins[0]),
        ("direct-2", origins[1]),
        ("nginx", proxy),
    ]:
        before = stats(origins)
        conn = http.client.HTTPConnection(*addr, timeout=4)
        try:
            connection = None
            for i in range(8):
                seq = f"{i:08x}"
                method = ("GET", "POST", "HEAD", "GET")[i % 4]
                status, headers, data = ask(
                    addr,
                    f"/lab/{seq}/64",
                    method,
                    b"p" * 1024 if method == "POST" else None,
                    conn,
                )
                if (
                    status != 200
                    or headers.get("X-Lab-Seq") != seq
                    or headers.get("Content-Length") != "64"
                    or data != (b"" if method == "HEAD" else seq.encode() + b"x" * 56)
                ):
                    raise ValueError(f"{name}: invalid {method} #{seq}")
                if conn.sock is None or (
                    connection is not None and conn.sock is not connection
                ):
                    raise ValueError(f"{name}: downstream keepalive not observed")
                connection = conn.sock
        finally:
            conn.close()
        after = stats(origins)
        requests = [a["requests"] - b["requests"] for a, b in zip(after, before)]
        connections = [
            a["connections"] - b["connections"] for a, b in zip(after, before)
        ]
        if (
            sum(requests) != 8
            or sum(connections) >= 8
            or (name == "nginx" and min(requests) == 0)
        ):
            raise ValueError(
                f"{name}: origin counters do not establish request delivery and reuse ({requests}, {connections})"
            )
        probes.append(
            {
                "arm": name,
                "requests": requests,
                "new_origin_connections": connections,
                "downstream_connections": 1,
            }
        )
    return probes
