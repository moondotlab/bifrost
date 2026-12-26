#!/usr/bin/env python3
"""Deterministic Go benchmark allocation and latency regression gate.

Runs the hot-path benchmark suites defined in baselines.json, checks that every
expected benchmark actually ran, fails hard on allocs/op or B/op regressions,
and warns (or fails with --strict-ns) on ns/op slowdowns.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

PKG_LINE_RE = re.compile(r"^pkg:\s+(\S+)\s*$")
BENCH_LINE_RE = re.compile(
    r"^(Benchmark[^\s]+?)(?:-\d+)?\s+"
    r"(\d+)\s+"
    r"([0-9.]+)\s+ns/op\s+"
    r"([0-9.]+)\s+B/op\s+"
    r"([0-9.]+)\s+allocs/op$"
)


def parse_bench_output_by_pkg(text: str) -> dict[str, dict[str, dict[str, float]]]:
    """Parse `go test -bench=... -benchmem` output grouped by package path."""
    grouped: dict[str, dict[str, dict[str, float]]] = {}
    current_pkg = ""
    for raw_line in text.splitlines():
        line = raw_line.strip()
        pm = PKG_LINE_RE.match(line)
        if pm:
            current_pkg = pm.group(1)
            grouped.setdefault(current_pkg, {})
            continue
        m = BENCH_LINE_RE.match(line)
        if not m:
            continue
        name = m.group(1)
        grouped.setdefault(current_pkg, {})[name] = {
            "iters": int(m.group(2)),
            "ns_op": float(m.group(3)),
            "b_op": float(m.group(4)),
            "allocs_op": float(m.group(5)),
        }
    return grouped


def parse_bench_output(text: str) -> dict[str, dict[str, float]]:
    """Parse single-package `go test -bench=... -benchmem` output keyed by base benchmark name."""
    results: dict[str, dict[str, float]] = {}
    for benchmarks in parse_bench_output_by_pkg(text).values():
        results.update(benchmarks)
    return results


def suite_pkg_suffix(suite: dict[str, Any]) -> str:
    """Return the normalized repo-relative package path suffix for matching `pkg:` lines."""
    suite_dir = str(suite.get("dir", "")).strip("/")
    pkg = str(suite.get("pkg", ".")).strip()
    if pkg in ("", "."):
        return suite_dir
    rel = pkg.lstrip("./").strip("/")
    if not suite_dir:
        return rel
    return f"{suite_dir}/{rel}"


def find_observed_for_suite(
    suite: dict[str, Any],
    grouped: dict[str, dict[str, dict[str, float]]],
) -> dict[str, dict[str, float]]:
    """Match a suite's package against `pkg:` headers parsed from combined benchmark output."""
    suffix = suite_pkg_suffix(suite)
    for pkg_path, benches in grouped.items():
        if pkg_path == suffix or pkg_path.endswith("/" + suffix):
            return benches
    # Fallback only when input had no `pkg:` header at all.
    if list(grouped.keys()) == [""]:
        return grouped[""]
    return {}


def evaluate_suite(
    suite_name: str,
    expected: dict[str, dict[str, Any]],
    observed: dict[str, dict[str, float]],
    strict_ns: bool = False,
) -> tuple[list[dict[str, Any]], bool]:
    """Compare observed benchmark metrics against baseline ceilings."""
    rows: list[dict[str, Any]] = []
    passed = True

    for bench_name, limits in expected.items():
        if bench_name not in observed:
            passed = False
            rows.append(
                {
                    "suite": suite_name,
                    "benchmark": bench_name,
                    "status": "FAIL",
                    "reason": "benchmark did not run (renamed or missing)",
                }
            )
            continue

        obs = observed[bench_name]
        allocs = obs["allocs_op"]
        b_op = obs["b_op"]
        ns_op = obs["ns_op"]

        max_allocs = float(limits["max_allocs"])
        max_bytes = float(limits["max_bytes"])
        warn_ns = float(limits["warn_ns"])

        failures: list[str] = []
        warnings: list[str] = []
        if allocs > max_allocs:
            failures.append(f"allocs/op {allocs:g} > {max_allocs:g}")
        if b_op > max_bytes:
            failures.append(f"B/op {b_op:g} > {max_bytes:g}")
        if ns_op > warn_ns:
            msg = f"ns/op {ns_op:.1f} > {warn_ns:g}"
            if strict_ns:
                failures.append(msg)
            else:
                warnings.append(msg)

        if failures:
            passed = False
            status = "FAIL"
            reason = "; ".join(failures + warnings)
        elif warnings:
            status = "WARN"
            reason = "; ".join(warnings)
        else:
            status = "PASS"
            reason = ""

        rows.append(
            {
                "suite": suite_name,
                "benchmark": bench_name,
                "status": status,
                "ns_op": ns_op,
                "b_op": b_op,
                "allocs_op": allocs,
                "max_allocs": max_allocs,
                "max_bytes": max_bytes,
                "warn_ns": warn_ns,
                "reason": reason,
            }
        )

    return rows, passed


def print_table(rows: list[dict[str, Any]]) -> None:
    print("| Suite | Benchmark | Status | ns/op (warn) | B/op (max) | allocs/op (max) | Detail |")
    print("| --- | --- | --- | ---: | ---: | ---: | --- |")
    for r in rows:
        if "ns_op" not in r:
            print(f"| `{r['suite']}` | `{r['benchmark']}` | **{r['status']}** | - | - | - | {r['reason']} |")
            continue
        print(
            f"| `{r['suite']}` | `{r['benchmark']}` | **{r['status']}** | "
            f"{r['ns_op']:.1f} ({r['warn_ns']:g}) | "
            f"{r['b_op']:g} ({r['max_bytes']:g}) | "
            f"{r['allocs_op']:g} ({r['max_allocs']:g}) | "
            f"{r['reason']} |"
        )


def main(argv: list[str] | None = None) -> int:
    default_baselines = Path(__file__).resolve().parent / "baselines.json"
    parser = argparse.ArgumentParser(description="Run Bifrost benchmark regression gate.")
    parser.add_argument("--baselines", default=str(default_baselines), help="Path to baselines.json")
    parser.add_argument("--repo-root", default=str(Path(__file__).resolve().parents[2]), help="Repository root directory")
    parser.add_argument("--benchtime", default="250ms", help="Go -benchtime value (default: 250ms)")
    parser.add_argument("--strict-ns", action="store_true", help="Treat ns/op warn threshold breaches as failures")
    parser.add_argument("--json-out", default="", help="Optional path to write JSON summary report")
    parser.add_argument("--parse-file", default="", help="Evaluate a saved benchmark output file instead of running go test")
    args = parser.parse_args(argv)

    with open(args.baselines, "r", encoding="utf-8") as fh:
        config = json.load(fh)

    suites = config.get("suites", [])
    if not suites:
        print("error: baselines.json contains no suites", file=sys.stderr)
        return 1

    all_rows: list[dict[str, Any]] = []
    overall_passed = True

    if args.parse_file:
        with open(args.parse_file, "r", encoding="utf-8") as fh:
            grouped = parse_bench_output_by_pkg(fh.read())
        for suite in suites:
            observed = find_observed_for_suite(suite, grouped)
            rows, ok = evaluate_suite(suite["name"], suite["benchmarks"], observed, strict_ns=args.strict_ns)
            all_rows.extend(rows)
            if not ok:
                overall_passed = False
    else:
        repo_root = Path(args.repo_root)
        for suite in suites:
            suite_dir = repo_root / suite["dir"]
            bench_names = list(suite["benchmarks"].keys())
            regex = "^(" + "|".join(re.escape(n) for n in bench_names) + ")$"
            cmd = [
                "go",
                "test",
                f"-bench={regex}",
                "-benchmem",
                f"-benchtime={args.benchtime}",
                "-run=^$",
                suite["pkg"],
            ]
            proc = subprocess.run(
                cmd,
                cwd=str(suite_dir),
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                env=os.environ.copy(),
                check=False,
            )
            if proc.returncode != 0:
                print(proc.stdout, file=sys.stderr)
                print(f"error: benchmark suite {suite['name']} exited with {proc.returncode}", file=sys.stderr)
                return 1
            observed = parse_bench_output(proc.stdout)
            rows, ok = evaluate_suite(suite["name"], suite["benchmarks"], observed, strict_ns=args.strict_ns)
            all_rows.extend(rows)
            if not ok:
                overall_passed = False

    print_table(all_rows)
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as fh:
            json.dump({"passed": overall_passed, "results": all_rows}, fh, indent=2)
    return 0 if overall_passed else 2


if __name__ == "__main__":
    raise SystemExit(main())
