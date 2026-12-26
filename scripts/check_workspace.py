#!/usr/bin/env python3
"""Verify locked production edges and compare released CLI metadata with v1 artifacts."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parent.parent
EDGES = {
    "urproxy-contract": set(),
    "urproxy-http1": {"urproxy-contract", "httparse"},
    "urproxy-route": {"urproxy-contract"},
    "urproxy-metrics": {"urproxy-contract"},
    "urproxy-io": {"urproxy-contract", "io-uring", "libc"},
    "urproxy-proxy": {"urproxy-contract", "urproxy-http1", "urproxy-route", "urproxy-metrics"},
    "urproxyd": {"urproxy-contract", "urproxy-io", "urproxy-route", "urproxy-metrics", "urproxy-proxy", "serde", "toml"},
}
EXPECTED_METHODS = ["GET", "HEAD", "POST"]


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def check_edges(metadata):
    members = set(metadata["workspace_members"])
    names = set()
    for pkg in metadata["packages"]:
        if pkg["id"] not in members:
            continue
        name = pkg["name"]
        require(name in EDGES, f"unapproved member {name}")
        names.add(name)
        require(pkg["edition"] == "2024" and pkg["publish"] == [], f"edition/publish: {name}")
        manifest = tomllib.loads(Path(pkg["manifest_path"]).read_text())
        require(manifest.get("lints", {}).get("workspace") is True, f"missing workspace lints: {name}")
        require(not manifest.get("target") and not manifest.get("build-dependencies"), f"unexpected scoped/build dependencies: {name}")
        direct = [d for d in pkg["dependencies"] if d["kind"] != "dev"]
        actual = {d["name"] for d in direct}
        require(actual == EDGES[name] and len(actual) == len(direct), f"{name}: wanted {sorted(EDGES[name])}, got {sorted(actual)}")
        for d in direct:
            dep = d["name"]
            require(d["kind"] is None and d["target"] is None and not d["optional"], f"scoped/optional {name}->{dep}")
            require(manifest["dependencies"][dep] == {"workspace": True}, f"not inherited: {name}->{dep}")
    require(names == set(EDGES), f"workspace members differ: {sorted(names)}")
    by_id = {p["id"]: p["name"] for p in metadata["packages"]}
    for n in metadata["resolve"]["nodes"]:
        if by_id[n["id"]] == "urproxy-contract":
            require("test-support" not in n["features"], "the scripted driver leaked into the normal graph")


def check_artifacts(binary):
    def data(relative):
        return tomllib.loads((ROOT / relative).read_text())
    dictionary, scenarios = data("contracts/metrics.toml"), data("bench/scenarios.toml")
    require(dictionary["version"] == scenarios["version"] == 1, "artifact format version")
    names = set()
    for metric in dictionary["metric"]:
        name = metric["name"]
        require(name not in names and name.startswith("urproxy_"), f"duplicate or non-UrProxy metric {name}")
        names.add(name)
        require(metric["type"] in {"gauge", "counter", "histogram"} and metric["unit"] and metric["event"], f"incomplete metric: {name}")
        require(all(label in dictionary["labels"] for label in metric["labels"]), f"unbounded label: {name}")
        if metric["type"] == "counter":
            require(name.endswith("_total"), f"counter naming: {name}")
    require({"urproxy_requests_total","urproxy_active_connections","urproxy_request_duration_seconds"} <= names, "canonical metrics missing")
    require({"outcome", "cause"} == set(dictionary["labels"]), "unexpected labels")
    scenarios_by_id = {s["id"]: s for s in scenarios["scenario"]}
    require(len(scenarios_by_id) == len(scenarios["scenario"]), "duplicate scenario id")
    require(all(s.get("kind") and s.get("oracle") for s in scenarios_by_id.values()), "missing scenario oracle")
    require(set(scenarios["arms"]) == {"A","B","C","control"}, "comparison arms")
    require(scenarios["timing"]["concurrency"] == [1,16,128,512], "concurrency matrix")
    require(scenarios["timing"]["minimum_successes_for_p999"] >= 100000, "tail evidence")
    output = subprocess.check_output([binary, "--print-capabilities"], text=True)
    lines = output.splitlines()
    require("kernel_probe=completed" in lines[0] and "actual=" in lines[0], "missing runtime route")
    caps = dict(line.split("=", 1) for line in lines[1:])
    require(caps["profile"] == scenarios["profile"], "HTTP profile drift")
    require(caps["methods"].split(",") == scenarios["methods"] == EXPECTED_METHODS, "method drift")
    require(caps["outcomes"].split(",") == dictionary["labels"]["outcome"], "outcome drift")
    require(list(map(int, caps["latency_buckets_us"].split(","))) == dictionary["latency_buckets_us"], "histogram boundary drift")
    # Offline config validation must also reject a FIFO without hanging.
    import os
    with tempfile.TemporaryDirectory() as scratch:
        fifo = Path(scratch) / "not-a-config"
        os.mkfifo(fifo)
        result = subprocess.run([binary, "--check-config", fifo], capture_output=True, timeout=5)
        require(result.returncode == 1 and b"regular file" in result.stderr, "FIFO must be rejected promptly")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    md = json.loads(subprocess.check_output(["cargo","metadata","--locked","--format-version","1"], cwd=ROOT))
    check_edges(md)
    # Make an unauthorized new edge to ensure the checker itself rejects drift.
    node = next(p for p in md["packages"] if p["name"] == "urproxy-contract")
    node["dependencies"].append({"name": "httparse", "kind": None})
    try:
        check_edges(md)
    except ValueError as error:
        require("wanted" in str(error), "negative dependency self-test hit the wrong guard")
    else:
        raise ValueError("negative dependency self-test was not detected")
    check_artifacts(args.binary.resolve())
    print("Verified 7 workspace members, direct dependency allowlist, feature isolation, v1 scenario/metric contracts and offline CLI.")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, OSError, subprocess.SubprocessError) as error:
        print(f"phase-0 contract check failed: {error}", file=sys.stderr)
        sys.exit(1)
