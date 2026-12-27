"""Compact open-loop evidence: validate the *entire* captured response before discarding its body."""

import argparse
import base64
import csv
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import urlsplit
from lab import HERE, dump
from run import record

COLUMNS = (
    "seq",
    "ticket",
    "timestamp",
    "latency_ns",
    "status",
    "bytes_sent",
    "bytes_in",
    "body_bytes",
    "body_sha256",
    "header_ticket",
    "header_length",
    "error",
    "verdict",
)


def compact(stream, destination, expected):
    suffix = b"x" * (expected["reply"] - 8)
    with gzip.open(
        destination, "wt", newline="", compresslevel=1, encoding="utf-8"
    ) as f:
        w = csv.writer(f)
        w.writerow(COLUMNS)
        for line in stream:
            event = json.loads(line)
            headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
            seq = event["seq"]
            error = event["error"]
            code = event["code"]
            url = urlsplit(event["url"])
            path = re.fullmatch(r"/lab/([0-9a-f]{8})/(64|4096|262144)", url.path)
            ticket = path[1] if path else ""
            h = headers.get("x-lab-seq", [])
            length = headers.get("content-length", [])
            data = base64.b64decode(event["body"] or "", validate=True)
            if error:
                verdict = (
                    "timeout"
                    if "timeout" in error.lower()
                    or "deadline exceeded" in error.lower()
                    else "transport"
                )
            elif code != 200:
                verdict = "status"
            elif (
                not path
                or int(path[2]) != expected["reply"]
                or event["method"] != expected["method"]
                or url.netloc != expected["address"]
            ):
                verdict = "target"
            elif h != [ticket] or length != [str(expected["reply"])]:
                verdict = "header"
            elif (
                event["bytes_out"] != expected["body"]
                or event["bytes_in"] != len(data)
                or data != ticket.encode() + suffix
            ):
                verdict = "content"
            else:
                verdict = "ok"
            w.writerow(
                (
                    seq,
                    ticket,
                    event["timestamp"],
                    event["latency"],
                    code,
                    event["bytes_out"],
                    event["bytes_in"],
                    len(data),
                    hashlib.sha256(data).hexdigest(),
                    ";".join(h),
                    ";".join(length),
                    error,
                    verdict,
                )
            )


def pipeline(path, stem, args, keepalive):
    spec = json.loads((path / (stem + ".targets.json")).read_text())
    procs = []
    logs = []
    statuses = {}

    def launch(name, cmd, stdin=None):
        err = (path / (stem + "-" + name + ".stderr")).open("wb")
        logs.append(err)
        with (path / "commands.jsonl").open("a") as f:
            f.write(json.dumps({"pipeline": stem, "part": name, "argv": cmd}) + "\n")
        p = subprocess.Popen(cmd, stdin=stdin, stdout=subprocess.PIPE, stderr=err)
        procs.append((name, p))
        if stdin:
            stdin.close()
        return p

    try:
        src = launch(
            "targets",
            [
                sys.executable,
                str(HERE / "targets.py"),
                str(path / (stem + ".targets.json")),
            ],
        )
        atk = launch(
            "attack",
            [
                "vegeta",
                "attack",
                "-format=json",
                "-lazy",
                f"-duration={args.seconds}s",
                f"-rate={args.rate}/s",
                "-timeout=5s",
                "-http2=false",
                "-keepalive=" + ("true" if keepalive else "false"),
                f"-max-workers={args.connections}",
                f"-workers={min(args.connections, args.threads)}",
                f"-connections={args.connections}",
                f"-max-connections={args.connections}",
                f"-max-body={spec['reply'] + 1}",
            ],
            src.stdout,
        )
        enc = launch("encode", ["vegeta", "encode", "-to", "json"], atk.stdout)
        compact(enc.stdout, path / (stem + ".requests.csv.gz"), spec)
        enc.stdout.close()
        for name, p in reversed(procs):
            statuses[name] = p.wait(timeout=6)
    finally:
        for name, p in reversed(procs):
            if p.poll() is None:
                p.kill()
            code = p.wait()
            statuses[name] = code
            record(path, stem + "-" + name, code)
        for f in logs:
            f.close()
    if any(statuses.values()):
        raise ValueError(f"pipeline failed: {statuses}")


def attack(a, path, phase, addr, seconds, keepalive=True):
    dump(
        path / (phase + ".targets.json"),
        dict(
            method=a.method,
            body=a.body,
            reply=a.reply,
            head=a.head,
            address=f"{addr[0]}:{addr[1]}",
            close=not keepalive,
        ),
    )
    cmd = [
        sys.executable,
        str(Path(__file__).resolve()),
        "--path",
        str(path),
        "--stem",
        phase,
        "--seconds",
        str(seconds),
        "--rate",
        str(a.rate),
        "--connections",
        str(a.connections),
        "--threads",
        str(a.threads),
    ]
    if not keepalive:
        cmd.append("--close")
    # A separate session lets a timed-out encoder/target pipe be reaped as a unit.
    with (path / (phase + ".log")).open("wb") as log:
        p = subprocess.Popen(
            cmd, stdout=log, stderr=subprocess.STDOUT, start_new_session=True
        )
        with (path / "commands.jsonl").open("a") as f:
            f.write(json.dumps({"step": phase, "argv": cmd}) + "\n")
        try:
            rc = p.wait(timeout=seconds + 30)
        except subprocess.TimeoutExpired:
            import signal

            os.killpg(p.pid, signal.SIGKILL)
            p.wait()
            rc = 124
        finally:
            if p.poll() is None:
                import signal

                os.killpg(p.pid, signal.SIGKILL)
                p.wait()
        record(path, phase, rc)
    if rc:
        raise RuntimeError(f"{phase}: compact stream failed, exit {rc}")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--path", type=Path, required=True)
    p.add_argument("--stem", required=True)
    for arg in ("seconds", "rate", "connections", "threads"):
        p.add_argument("--" + arg, type=int, required=True)
    p.add_argument("--close", action="store_true")
    a = p.parse_args()
    pipeline(a.path, a.stem, a, not a.close)
