#!/usr/bin/env python3
"""Own a temporary, disconnected Linux bridge and four net namespaces. Never touch host interfaces."""

import contextlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

ROLES = {"client": 2, "proxy": 10, "origin1": 11, "origin2": 12}
HERE = Path(__file__).resolve().parent


def call(args):
    return subprocess.run(args, check=True, text=True, stdout=subprocess.PIPE).stdout


def supervise(args):
    parent = os.environ.pop("URPROXY_OUTER_NETNS")
    current = os.readlink("/proc/self/ns/net")
    if (
        parent == current
        or os.geteuid() != 0
        or sorted(json.loads(call(["ip", "-j", "link"])), key=lambda x: x["ifindex"])[
            0
        ]["ifname"]
        != "lo"
        or len(json.loads(call(["ip", "-j", "link"]))) != 1
    ):
        raise RuntimeError("refuse to configure a shared or nonempty network namespace")
    call(["ip", "link", "add", "u3br", "type", "bridge"])
    call(["ip", "link", "set", "u3br", "up"])
    roles = {}
    facts = {}
    env = os.environ.copy()
    with contextlib.ExitStack() as stack:
        for role, last in ROLES.items():
            proc = subprocess.Popen(["unshare", "--net", "sleep", "infinity"])
            stack.callback(lambda p=proc: (p.terminate(), p.wait()))
            deadline = time.monotonic() + 3
            while os.readlink(f"/proc/{proc.pid}/ns/net") == current:
                if proc.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError("child namespace setup failed")
                time.sleep(0.01)
            ns = ["nsenter", f"--net=/proc/{proc.pid}/ns/net", "--"]
            roles[role] = proc.pid
            host = f"u3h{last}"
            peer = f"u3p{last}"
            call(["ip", "link", "add", host, "type", "veth", "peer", "name", peer])
            call(["ip", "link", "set", host, "master", "u3br"])
            call(["ip", "link", "set", host, "up"])
            call(["ip", "link", "set", peer, "netns", str(proc.pid)])
            call(ns + ["ip", "link", "set", "lo", "up"])
            call(ns + ["ip", "link", "set", peer, "name", "lab0"])
            call(ns + ["ip", "address", "add", f"10.79.0.{last}/24", "dev", "lab0"])
            call(ns + ["ip", "link", "set", "lab0", "up"])
            facts[role] = {
                "addresses": json.loads(call(ns + ["ip", "-j", "address", "show"])),
                "routes": json.loads(call(ns + ["ip", "-j", "route", "show"])),
            }
        env["URPROXY_PHASE3_NS"] = json.dumps(roles)
        env["URPROXY_PHASE3_FABRIC"] = json.dumps(facts)
        cmd = [
            "nsenter",
            f"--net=/proc/{roles['client']}/ns/net",
            "--",
            sys.executable,
            str(HERE / "phase3.py"),
            *args,
        ]
        return subprocess.run(cmd, env=env).returncode


if __name__ == "__main__":
    if os.environ.get("URPROXY_OUTER_NETNS"):
        raise SystemExit(supervise(sys.argv[1:]))
    if len(sys.argv) == 1 or "--help" in sys.argv:
        print(
            "phase3_netns.py <all arguments accepted by phase3.py>; requires unprivileged user/net namespaces, iproute2, nsenter"
        )
        raise SystemExit(0)
    env = os.environ | {"URPROXY_OUTER_NETNS": os.readlink("/proc/self/ns/net")}
    os.execvpe(
        "unshare",
        [
            "unshare",
            "--user",
            "--map-root-user",
            "--net",
            "--",
            sys.executable,
            str(Path(__file__).resolve()),
            *sys.argv[1:],
        ],
        env,
    )
