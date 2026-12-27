#!/usr/bin/env python3
"""Run Zeta's offline detection accuracy audit suite and emit a Markdown report."""

from __future__ import annotations

import argparse
import platform
import subprocess
import sys
from pathlib import Path

import harness

MAIN_CLASS = "io.github.hyshmily.zeta.benchmark.accuracy.DetectionAccuracyAudit"
DEFAULT_JAR = harness.BENCHMARK_JAR
DEFAULT_TIMEOUT_S = 300.0

run_java = harness.run_java
fenced = harness.fenced


def read_java_version(java: str, timeout_s: float = DEFAULT_TIMEOUT_S) -> str:
    """Return the version banner reported by `java -version`."""
    return harness.read_java_version(java, timeout_s, runner=run_java)


def build_command(jar: Path, seed: int | None = None, scenarios: str | None = None) -> list[str]:
    """Build the Java argument vector for DetectionAccuracyAudit."""
    args = ["-cp", str(jar), MAIN_CLASS]
    if seed is not None:
        args += ["--seed", str(seed)]
    if scenarios:
        args += ["--scenarios", scenarios]
    return args


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run DetectionAccuracyAudit and emit a Markdown report.")
    parser.add_argument("--jar", type=Path, default=DEFAULT_JAR, help=f"Shaded benchmark JAR (default: {DEFAULT_JAR})")
    parser.add_argument("--output", type=Path, help="Write the Markdown report to this path instead of stdout.")
    parser.add_argument("--seed", type=int, help="Optional deterministic PRNG seed passed to DetectionAccuracyAudit.")
    parser.add_argument("--scenarios", help="Optional comma-separated scenario names to execute.")
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT_S,
        help=f"Timeout in seconds for the java invocation (default: {DEFAULT_TIMEOUT_S:g})",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    jar = args.jar.resolve()
    if not jar.is_file():
        print(f"ERROR: benchmark JAR not found: {jar}", file=sys.stderr)
        return 1
    try:
        java = harness.resolve_java()
        java_version = read_java_version(java, args.timeout)
    except (FileNotFoundError, RuntimeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    cmd_args = build_command(jar, seed=args.seed, scenarios=args.scenarios)
    try:
        result = run_java(java, cmd_args, args.timeout)
    except subprocess.TimeoutExpired:
        print(f"ERROR: DetectionAccuracyAudit timed out after {args.timeout:g}s", file=sys.stderr)
        return 1

    stdout, stderr = result.stdout.strip(), result.stderr.strip()
    if result.returncode != 0:
        print(f"ERROR: DetectionAccuracyAudit failed (exit {result.returncode})", file=sys.stderr)
        detail = "\n".join(filter(None, (stderr, stdout)))
        if detail:
            print(detail, file=sys.stderr)
        return 1

    sections = [
        "# Zeta Detection Accuracy Audit",
        "",
        "## Runner Environment",
        "",
        f"- Java Executable: `{java}`",
        f"- OS: `{platform.system()} {platform.release()}` (`{platform.version()}`)",
        f"- Architecture: `{platform.machine()}`",
        f"- Benchmark JAR: `{jar}`",
        "",
        *fenced(java_version),
        stdout,
        "",
    ]
    if stderr:
        sections += ["### stderr", "", *fenced(stderr)]

    report = "\n".join(sections).rstrip() + "\n"
    harness.emit_report(report, args.output, "detection accuracy report")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
