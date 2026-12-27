import base64
import io
import json
from pathlib import Path
import tempfile
import unittest
from types import SimpleNamespace
from analyze import vegeta
from phase3 import plan
from phase3_fixture import capacity, make_config
from phase3_matrix import catalog
from phase3_report import opensummary, resample, valid
from phase3_stream import compact


class Stage3(unittest.TestCase):
    def test_schedule_controls_first_balanced_within_each_candidate(self):
        candidates = ["pool", "provided", "nginx"]
        schedule = list(plan("formal", candidates, 7, 5, "epoll"))
        self.assertEqual(schedule, list(plan("formal", candidates, 7, 5, "epoll")))
        self.assertEqual([s[0] for s in schedule[:16]], ["control"] * 2 + ["aa"] * 14)
        sides = [
            {side for s, n, side, _ in schedule if s == "aa" and n == r}
            for r in range(1, 8)
        ]
        self.assertEqual(sides, [{"0", "1"}] * 7)
        orders = [
            [a for s, n, _, a in schedule if s == "compare" and n == r]
            for r in range(1, 8)
        ]
        self.assertTrue(
            all(sorted(o) == sorted(["epoll", *candidates]) for o in orders)
        )
        self.assertIn(sum(o[0] == "epoll" for o in orders), (3, 4))

    def test_limits_include_skew_not_just_average(self):
        for workers in (1, 4):
            for c in (1, 16, 128, 512):
                clients, blocks, ops, b = capacity(workers, c)
                self.assertGreaterEqual(
                    min(clients, (blocks - 16) // 8, (ops - 33) // 4), c
                )
                self.assertEqual(b, (blocks + 2 * clients + 1) * 16384 * workers)

    def test_distinct_axes_and_real_regimes(self):
        rows = list(catalog())
        specs = dict(rows)
        self.assertEqual(len(rows), len(specs))
        self.assertEqual(len(rows), 327)
        self.assertEqual(sum("control_cell" in v for _, v in rows), 256)
        for _, v in rows:
            if "control_cell" in v:
                self.assertEqual(specs[v["control_cell"]]["tool"], "wrk")

    def test_compact_matches_full_reference_and_exposes_corruptions(self):
        with tempfile.TemporaryDirectory() as t:
            p = Path(t)
            spec = {
                "address": "127.0.0.1:48100",
                "method": "POST",
                "reply": 64,
                "body": 1024,
            }

            def event(i):
                key = f"{i:08x}"
                data = key.encode() + b"x" * 56
                return dict(
                    seq=i,
                    code=200,
                    timestamp=f"2026-12-27T00:00:00.{(i + 1) * 100000:06d}Z",
                    latency=10000 + i,
                    bytes_out=1024,
                    bytes_in=64,
                    error="",
                    body=base64.b64encode(data).decode(),
                    method="POST",
                    url=f"http://127.0.0.1:48100/lab/{key}/64",
                    headers={"X-Lab-Seq": [key], "Content-Length": ["64"]},
                )

            def write(events):
                text = "".join(json.dumps(e) + "\n" for e in events)
                (p / "f.jsonl").write_text(text)
                compact(io.StringIO(text), p / "f.requests.csv.gz", spec)

            rows = [event(i) for i in range(3)]
            write(rows)
            raw = vegeta(p, "f", 1)
            out = opensummary(p, "f", 1, 4)
            for k in (
                "success",
                "p50_ns",
                "p90_ns",
                "p99_ns",
                "p999_ns",
                "valid_rps",
                "nonvalid_http",
            ):
                self.assertEqual(raw[k], out[k])
            self.assertEqual(out["missing_offers"], 1)
            self.assertIsNone(out["p999_ns"])
            self.assertIsNone(resample([1.0] * 6, 1))
            rows[0]["body"] = base64.b64encode(b"z" * 64).decode()
            rows[1]["headers"]["Content-Length"] = ["63"]
            rows[2].update(code=0, body="", error="deadline exceeded", bytes_in=0)
            write(rows)
            x = opensummary(p, "f", 1, 3)
            self.assertEqual(
                (x["success"], x["nonvalid_http"], x["timeouts"]), (0, 2, 1)
            )
            write([event(0), event(0)])
            with self.assertRaises(ValueError):
                opensummary(p, "f", 1, 2)

    def test_success_and_servers_account_for_inflight_not_arbitrary_loss(self):
        row = {
            "success": 42,
            "origin_bad_bodies": 0,
            "origin_requests": 43,
            "connections": 1,
        }
        self.assertTrue(valid(row))
        self.assertFalse(valid(row | {"origin_requests": 44}))
        self.assertFalse(valid(row | {"missing_offers": 1}))
        self.assertFalse(valid(row | {"origin_requests": 41}))
        self.assertFalse(valid(row | {"timeouts": 1}))

    def test_variants_really_change_the_configuration(self):
        with tempfile.TemporaryDirectory() as td:
            import tomllib

            path = Path(td)
            a = SimpleNamespace(workers=4, connections=512)
            orig = [("127.0.0.1", 10001), ("127.0.0.1", 10002)]
            for variant, group, key, value in [
                ("batch64", "engine", "batch", 64),
                ("least-connections", "balancing", "algorithm", "least-connections"),
                ("no-upstream-keepalive", "limits", "deadlines", None),
            ]:
                self.assertEqual(
                    make_config(path, a, "pool:" + variant, orig, 10003, 10004),
                    "Ring(Pool)",
                )
                data = tomllib.loads((path / "server.toml").read_text())
                self.assertEqual(data["engine"]["mode"], "uring")
                self.assertEqual(data["engine"]["buffers"], "pool")
                self.assertEqual(
                    data[group][key]
                    if value is not None
                    else data[group][key]["pool_requests"],
                    value if value is not None else 1,
                )


if __name__ == "__main__":
    unittest.main()
