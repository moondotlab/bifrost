#!/usr/bin/env python3
"""Unit tests for benchcheck.py and baselines.json."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import benchcheck  # noqa: E402


SAMPLE_OUTPUT = """
goos: darwin
goarch: arm64
pkg: github.com/maximhq/bifrost/plugins/usergate
BenchmarkShardedLRUGetHit-16                      \t100000000\t        10.40 ns/op\t       0 B/op\t       0 allocs/op
BenchmarkAuthenticateAPIKeyL1Hit-16               \t10129231\t       119.8 ns/op\t       0 B/op\t       0 allocs/op
BenchmarkPostLLMHookIntermediateStreamChunk-16    \t90384702\t        13.32 ns/op\t       0 B/op\t       0 allocs/op
PASS
"""

MULTI_PKG_COLLISION_OUTPUT = """
pkg: github.com/maximhq/bifrost/plugins/usergate
BenchmarkPostLLMHookIntermediateStreamChunk-16    \t90000000\t        12.00 ns/op\t       0 B/op\t       0 allocs/op
pkg: github.com/maximhq/bifrost/plugins/telemetry
BenchmarkPostLLMHookIntermediateStreamChunk-16    \t  100000\t      1500.0 ns/op\t    1700 B/op\t      23 allocs/op
"""


class BenchCheckTest(unittest.TestCase):
    def test_parse_bench_output(self) -> None:
        parsed = benchcheck.parse_bench_output(SAMPLE_OUTPUT)
        self.assertEqual(len(parsed), 3)
        self.assertAlmostEqual(parsed["BenchmarkShardedLRUGetHit"]["ns_op"], 10.40)
        self.assertEqual(parsed["BenchmarkAuthenticateAPIKeyL1Hit"]["allocs_op"], 0.0)
        self.assertEqual(parsed["BenchmarkPostLLMHookIntermediateStreamChunk"]["b_op"], 0.0)

    def test_parse_file_handles_duplicate_benchmark_names_across_packages(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            baselines_path = Path(tmp) / "baselines.json"
            bench_path = Path(tmp) / "bench.txt"
            json_out = Path(tmp) / "report.json"

            baselines_path.write_text(
                json.dumps(
                    {
                        "suites": [
                            {
                                "name": "plugins/usergate",
                                "dir": "plugins/usergate",
                                "pkg": ".",
                                "benchmarks": {
                                    "BenchmarkPostLLMHookIntermediateStreamChunk": {
                                        "max_allocs": 0,
                                        "max_bytes": 0,
                                        "warn_ns": 100,
                                    }
                                },
                            },
                            {
                                "name": "plugins/telemetry",
                                "dir": "plugins/telemetry",
                                "pkg": ".",
                                "benchmarks": {
                                    "BenchmarkPostLLMHookIntermediateStreamChunk": {
                                        "max_allocs": 26,
                                        "max_bytes": 2200,
                                        "warn_ns": 10000,
                                    }
                                },
                            },
                        ]
                    }
                ),
                encoding="utf-8",
            )
            bench_path.write_text(MULTI_PKG_COLLISION_OUTPUT, encoding="utf-8")

            rc = benchcheck.main(
                ["--baselines", str(baselines_path), "--parse-file", str(bench_path), "--json-out", str(json_out)]
            )
            self.assertEqual(rc, 0)
            report = json.loads(json_out.read_text(encoding="utf-8"))
            self.assertTrue(report["passed"])
            by_suite = {r["suite"]: r for r in report["results"]}
            self.assertEqual(by_suite["plugins/usergate"]["allocs_op"], 0.0)
            self.assertEqual(by_suite["plugins/telemetry"]["allocs_op"], 23.0)

    def test_alloc_regression_fails(self) -> None:
        expected = {
            "BenchmarkShardedLRUGetHit": {"max_allocs": 0, "max_bytes": 0, "warn_ns": 100},
        }
        observed = {
            "BenchmarkShardedLRUGetHit": {"iters": 100, "ns_op": 20.0, "b_op": 0.0, "allocs_op": 1.0},
        }
        rows, ok = benchcheck.evaluate_suite("usergate", expected, observed)
        self.assertFalse(ok)
        self.assertEqual(rows[0]["status"], "FAIL")
        self.assertIn("allocs/op 1 > 0", rows[0]["reason"])

    def test_bytes_regression_fails(self) -> None:
        expected = {
            "BenchmarkStoreGetSet": {"max_allocs": 0, "max_bytes": 0, "warn_ns": 500},
        }
        observed = {
            "BenchmarkStoreGetSet": {"iters": 100, "ns_op": 80.0, "b_op": 16.0, "allocs_op": 0.0},
        }
        rows, ok = benchcheck.evaluate_suite("kvstore", expected, observed)
        self.assertFalse(ok)
        self.assertEqual(rows[0]["status"], "FAIL")
        self.assertIn("B/op 16 > 0", rows[0]["reason"])

    def test_missing_benchmark_fails(self) -> None:
        expected = {
            "BenchmarkMissing": {"max_allocs": 0, "max_bytes": 0, "warn_ns": 100},
        }
        rows, ok = benchcheck.evaluate_suite("usergate", expected, {})
        self.assertFalse(ok)
        self.assertEqual(rows[0]["status"], "FAIL")
        self.assertIn("did not run", rows[0]["reason"])

    def test_ns_warning_vs_strict(self) -> None:
        expected = {
            "BenchmarkShardedLRUGetHit": {"max_allocs": 0, "max_bytes": 0, "warn_ns": 10},
        }
        observed = {
            "BenchmarkShardedLRUGetHit": {"iters": 100, "ns_op": 25.0, "b_op": 0.0, "allocs_op": 0.0},
        }
        rows, ok = benchcheck.evaluate_suite("usergate", expected, observed, strict_ns=False)
        self.assertTrue(ok)
        self.assertEqual(rows[0]["status"], "WARN")

        rows_strict, ok_strict = benchcheck.evaluate_suite("usergate", expected, observed, strict_ns=True)
        self.assertFalse(ok_strict)
        self.assertEqual(rows_strict[0]["status"], "FAIL")

    def test_baselines_json_schema(self) -> None:
        path = Path(__file__).resolve().parent / "baselines.json"
        data = json.loads(path.read_text(encoding="utf-8"))
        self.assertIn("suites", data)
        self.assertGreaterEqual(len(data["suites"]), 4)
        for suite in data["suites"]:
            self.assertIn("name", suite)
            self.assertIn("dir", suite)
            self.assertIn("pkg", suite)
            self.assertGreater(len(suite["benchmarks"]), 0)
            for bname, limits in suite["benchmarks"].items():
                self.assertTrue(bname.startswith("Benchmark"))
                for key in ("max_allocs", "max_bytes", "warn_ns"):
                    self.assertIn(key, limits)


if __name__ == "__main__":
    unittest.main()
