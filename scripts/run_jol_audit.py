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
DEFAULT_JAR = harness.ROOT / "benchmark" / "target" / "benchmarks.jar"
DEFAULT_TIMEOUT_S = 120.0
OOPS_FLAGS = ("-XX:+UseCompressedOops", "-XX:-UseCompressedOops")


def run_java(java: str, args: list[str], timeout_s: float) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [java, *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
        timeout=timeout_s,
    )


def read_java_version(java: str, timeout_s: float = DEFAULT_TIMEOUT_S) -> str:
    """Return the version banner reported by `java -version`."""
    try:
        proc = run_java(java, ["-version"], timeout_s)
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"java -version timed out after {timeout_s:g}s") from exc
    banner = (proc.stderr or proc.stdout).strip()
    if proc.returncode != 0:
        raise RuntimeError(f"java -version failed with exit code {proc.returncode}: {banner}")
    return banner


def audit(java: str, jar: Path, oops_flag: str, timeout_s: float) -> subprocess.CompletedProcess[str]:
    """Execute ObjectLayoutAudit for a single compressed-oops JVM mode."""
    return run_java(java, ["-cp", str(jar), "-Djol.magicFieldOffset=true", oops_flag, MAIN_CLASS], timeout_s)


def fenced(text: str) -> list[str]:
    return ["```text", text, "```", ""]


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
        try:
            result = audit(java, jar, flag, args.timeout)
        except subprocess.TimeoutExpired:
            failed.append(f"{flag} (timed out after {args.timeout:g}s)")
            continue
        stdout, stderr = result.stdout.strip(), result.stderr.strip()
        if result.returncode != 0:
            failed.append(f"{flag} (exit {result.returncode})")
            print(f"ERROR: ObjectLayoutAudit failed for {flag} (exit {result.returncode})", file=sys.stderr)
            if detail := "\n".join(filter(None, (stderr, stdout))):
                print(detail, file=sys.stderr)
            continue
        sections += [f"## Mode: `{flag}`", "", stdout, ""]
        if stderr:
            sections += [f"### stderr (`{flag.removeprefix('-XX:')}`)", "", *fenced(stderr)]

    if failed:
        print(f"ERROR: JOL audit failed for mode(s): {', '.join(failed)}", file=sys.stderr)
        return 1

    report = "\n".join(sections).rstrip() + "\n"
    if args.output is None:
        sys.stdout.write(report)
    else:
        output = args.output.resolve()
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(report, encoding="utf-8")
        print(f"Wrote JOL layout report to {output}")
    harness.append_step_summary(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
