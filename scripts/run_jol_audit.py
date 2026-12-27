#!/usr/bin/env python3
"""Run Zeta's JOL object-layout audit under both compressed and uncompressed oops."""

from __future__ import annotations

import argparse
import platform
import subprocess
import sys
from pathlib import Path

import harness

MAIN_CLASS = "io.github.hyshmily.zeta.benchmark.ObjectLayoutAudit"
DEFAULT_JAR = harness.BENCHMARK_JAR
DEFAULT_TIMEOUT_S = 120.0
OOPS_FLAGS = ("-XX:+UseCompressedOops", "-XX:-UseCompressedOops")

run_java = harness.run_java
fenced = harness.fenced


def read_java_version(java: str, timeout_s: float = DEFAULT_TIMEOUT_S) -> str:
    """Return the version banner reported by `java -version`."""
    return harness.read_java_version(java, timeout_s, runner=run_java)


def audit(java: str, jar: Path, oops_flag: str, timeout_s: float) -> subprocess.CompletedProcess[str]:
    """Execute ObjectLayoutAudit for a single compressed-oops JVM mode."""
    return run_java(java, ["-cp", str(jar), "-Djol.magicFieldOffset=true", oops_flag, MAIN_CLASS], timeout_s)


def _run_mode(java: str, jar: Path, flag: str, timeout_s: float) -> tuple[list[str], str | None]:
    try:
        result = audit(java, jar, flag, timeout_s)
    except subprocess.TimeoutExpired:
        return [], f"{flag} (timed out after {timeout_s:g}s)"
    stdout, stderr = result.stdout.strip(), result.stderr.strip()
    if result.returncode != 0:
        print(f"ERROR: ObjectLayoutAudit failed for {flag} (exit {result.returncode})", file=sys.stderr)
        detail = "\n".join(filter(None, (stderr, stdout)))
        if detail:
            print(detail, file=sys.stderr)
        return [], f"{flag} (exit {result.returncode})"
    lines = [f"## Mode: `{flag}`", "", stdout, ""]
    if stderr:
        lines += [f"### stderr (`{flag.removeprefix('-XX:')}`)", "", *fenced(stderr)]
    return lines, None


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run ObjectLayoutAudit under +UseCompressedOops and -UseCompressedOops.")
    parser.add_argument("--jar", type=Path, default=DEFAULT_JAR, help=f"Shaded benchmark JAR (default: {DEFAULT_JAR})")
    parser.add_argument("--output", type=Path, help="Write the Markdown report to this path instead of stdout.")
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT_S,
        help=f"Timeout in seconds for each java invocation (default: {DEFAULT_TIMEOUT_S:g})",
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

    sections = [
        "# Zeta JOL Object Layout Audit",
        "",
        "## Environment",
        "",
        f"- Java Executable: `{java}`",
        f"- OS: `{platform.system()} {platform.release()}` (`{platform.version()}`)",
        f"- Architecture: `{platform.machine()}`",
        f"- Benchmark JAR: `{jar}`",
        "",
        *fenced(java_version),
    ]
    failed: list[str] = []
    for flag in OOPS_FLAGS:
        mode_sections, error = _run_mode(java, jar, flag, args.timeout)
        if error is not None:
            failed.append(error)
        else:
            sections.extend(mode_sections)

    if failed:
        print(f"ERROR: JOL audit failed for mode(s): {', '.join(failed)}", file=sys.stderr)
        return 1

    report = "\n".join(sections).rstrip() + "\n"
    harness.emit_report(report, args.output, "JOL layout report")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
