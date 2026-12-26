#!/usr/bin/env python3
"""Validate actual generated exposition against the frozen finite inventory (in addition to promtool)."""

import sys
import tomllib
from pathlib import Path

with (Path(__file__).resolve().parents[1] / "contracts/metrics.toml").open("rb") as f:
    spec = tomllib.load(f)
families = {}
series = set()
for line in sys.stdin:
    if line.startswith("# TYPE "):
        _, _, name, kind = line.split()
        if name in families:
            raise ValueError("repeated TYPE: " + name)
        families[name] = kind
    elif line.strip() and not line.startswith("#"):
        name = line.split()[0]
        if name in series:
            raise ValueError("duplicate series: " + name)
        series.add(name)
expected = set()
for metric in spec["metric"]:
    name, kind = metric["name"], metric["type"]
    if families.pop(name, None) != kind:
        raise ValueError("missing/wrong TYPE: " + name)
    if kind == "histogram":
        expected.update([name + "_count", name + "_sum", name + '_bucket{le="+Inf"}'])
        for micros in spec["latency_buckets_us"]:
            expected.add(
                name
                + '_bucket{le="'
                + f"{micros // 1_000_000}.{micros % 1_000_000:06d}"
                + '"}'
            )
    elif metric["labels"]:
        [label] = metric["labels"]
        expected.update(
            name + "{" + label + '="' + value + '"}' for value in spec["labels"][label]
        )
    else:
        expected.add(name)
if families or expected != series:
    raise ValueError(
        f"dictionary drift: extra TYPEs {families}; differing series {expected ^ series}"
    )
