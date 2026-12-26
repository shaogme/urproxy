"""No network. Fault injection in measurement files must not manufacture a win."""

import base64
import json
import tempfile
import unittest
from pathlib import Path

from analyze import interval, rank, vegeta, wrk


class AnalysisTests(unittest.TestCase):
    def test_nearest_rank_and_round_pairing(self):
        self.assertIsNone(rank([], 0.99))
        self.assertEqual(rank([1, 2, 3, 4], 0.5), 2)
        self.assertEqual(interval([1.0] * 7, 123), [1.0, 1.0])

    def test_failed_or_wrong_samples_never_enter_success_quantiles(self):
        data = {
            "error": "",
            "code": 200,
            "url": "http://127.0.0.1/lab/00000001/64",
            "latency": 123,
            "body": base64.b64encode(b"00000001" + b"x" * 56).decode(),
            "headers": {"X-Lab-Seq": ["00000001"]},
        }
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rows = [
                data,
                data | {"latency": 2, "error": "timeout"},
                data | {"code": 404},
                data | {"url": "http://127.0.0.1/lab/00000002/64", "body": "eA=="},
            ]
            (root / "s.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
            r = vegeta(root, "s", 2)
            self.assertEqual(
                (r["attempts"], r["success"], r["nonvalid_http"], r["timeouts"]),
                (4, 1, 2, 1),
            )
            self.assertEqual(r["p99_ns"], 123)
            self.assertIsNone(r["p999_ns"])

    def test_wrk_needs_its_application_oracle(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "s.log").write_text("Requests/sec: 9000\n")
            with self.assertRaises(ValueError):
                wrk(root, "s")


if __name__ == "__main__":
    unittest.main()
