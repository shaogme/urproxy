"""A structurally present directory is not evidence of a successful formal cell."""

import csv
from pathlib import Path
import tempfile
import unittest
from lab import dump
from phase3 import plan
from phase3_report import rebuild


class ResearchGates(unittest.TestCase):
    def fixture(self, root):
        cfg = dict(
            connections=1,
            workers=1,
            seconds=60,
            warmup=20,
            rounds=7,
            seed=42,
            rate=2000,
            tool="wrk",
            mode="formal",
            arms="pool",
            baseline="epoll",
        )
        dump(
            root / "manifest.json",
            dict(config=cfg, clock_ticks=100, process_placement={"proxy": [0]}),
        )
        schedule = list(plan("formal", ["pool"], 7, 42, "epoll"))
        dump(root / "schedule.json", schedule)
        rows = []
        exits = []
        for ix, (s, r, side, arm) in enumerate(schedule):
            d = root / f"arm{ix:03}"
            d.mkdir()
            mode = {"epoll": "Epoll", "pool": "Ring(Pool)"}.get(arm, arm)
            dump(d / "fixture.json", dict(arm=arm, selected=mode))
            exits.append([d.name, 0])
            for ph, t in (("warmup", 20), ("measure", 60)):
                n = (400 if "direct" in arm else 200 if arm == "epoll" else 100) * t
                rows.append(
                    dict(
                        path=d.name,
                        series=s,
                        round=r,
                        side=side,
                        arm=arm,
                        phase=ph,
                        seconds=t,
                        wall_s=t,
                    )
                )
                (d / (ph + ".log")).write_text(
                    f"LAB {t * 1000000} {n} {n} 0 0 0 0 0 0\n"
                )
                dump(
                    d / (ph + "-origins.json"),
                    [dict(requests=n, connections=1, bad_bodies=0)],
                )
                for end in ("before", "after"):
                    dump(
                        d / (ph + "-" + end + ".json"),
                        dict(softirqs="", stat="", processes={}),
                    )
        with (root / "exit-codes.tsv").open("w", newline="") as f:
            csv.writer(f, delimiter="\t").writerows(exits)
        self.write_rows(root, rows)
        return rows

    def write_rows(self, root, rows):
        with (root / "timings.csv").open("w", newline="") as f:
            w = csv.DictWriter(f, rows[0])
            w.writeheader()
            w.writerows(rows)

    def test_control_uncertainty_does_not_turn_into_a_win(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d)
            rows = self.fixture(p)
            x = rebuild(p)
            self.assertEqual(
                x["comparisons"]["pool"]["valid_rps"]["qualified_comparison"], "lower"
            )
            for r in rows:
                if r["series"] == "aa" and r["side"] == "1" and r["phase"] == "measure":
                    arm = p / r["path"]
                    f = arm / "measure.log"
                    f.write_text("LAB 60000000 18000 18000 0 0 0 0 0 0\n")
                    dump(
                        arm / "measure-origins.json",
                        [dict(requests=18000, connections=1, bad_bodies=0)],
                    )
            x = rebuild(p)
            self.assertEqual(
                x["comparisons"]["pool"]["valid_rps"]["qualified_comparison"],
                "A/A outside stability band",
            )
            self.assertIsNone(x["comparisons"]["pool"]["p999_ns"]["bootstrap95"])
            self.write_rows(p, rows[1:])
            with self.assertRaisesRegex(ValueError, "missing warmup"):
                rebuild(p)

    def test_fallback_missing_exit_or_manipulated_raw_duration_fail(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d)
            rows = self.fixture(p)
            r = next(r for r in rows if r["arm"] == "pool" and r["phase"] == "measure")
            a = p / r["path"]
            orig = (a / "fixture.json").read_text()
            dump(a / "fixture.json", dict(arm="pool", selected="Epoll"))
            with self.assertRaisesRegex(ValueError, "actual backend"):
                rebuild(p)
            (a / "fixture.json").write_text(orig)
            f = a / "measure.log"
            save = f.read_text()
            f.write_text(save.replace("60000000", "1000000"))
            with self.assertRaisesRegex(ValueError, "raw wrk clock"):
                rebuild(p)
            f.write_text(save)
            (p / "exit-codes.tsv").write_text("")
            with self.assertRaisesRegex(ValueError, "successful arm shutdowns"):
                rebuild(p)


if __name__ == "__main__":
    unittest.main()
