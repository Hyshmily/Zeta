"""Shared plumbing for Zeta's harness scripts: repository root, POM queries, Java runner, report output."""

from __future__ import annotations

import os
import pathlib
import shutil
import subprocess
import sys
from collections.abc import Callable
from xml.etree import ElementTree

ROOT = pathlib.Path(__file__).resolve().parent.parent
BENCHMARK_JAR = ROOT / "benchmark" / "target" / "benchmarks.jar"

JavaRunner = Callable[[str, list[str], float], subprocess.CompletedProcess[str]]


def _any_ns(path: str) -> str:
    """Prefix every tag step of an ElementPath with ``{*}`` so it matches tags in any (or no) namespace."""
    return "/".join(step if step in ("", ".", "..", "*") else "{*}" + step for step in path.split("/"))


def find_all(elem: ElementTree.Element, path: str) -> list[ElementTree.Element]:
    return list(elem.iterfind(_any_ns(path)))


def find_texts(elem: ElementTree.Element, path: str) -> list[str]:
    """Return the stripped, non-blank texts of every element at ``path``."""
    texts: list[str] = []
    for node in find_all(elem, path):
        text = (node.text or "").strip()
        if text:
            texts.append(text)
    return texts


def find_text(elem: ElementTree.Element, path: str) -> str | None:
    """Return the first stripped, non-blank text at ``path``, or None."""
    return next(iter(find_texts(elem, path)), None)


def pom_version(pom: pathlib.Path) -> str:
    """Return the version ``pom`` declares, or the parent version it inherits when it declares none."""
    project = ElementTree.parse(pom).getroot()
    version = find_text(project, "version") or find_text(project, "parent/version")
    if version is None:
        raise ValueError(f"No project or parent version in {pom}")
    return version


def pom_artifact_id(pom: pathlib.Path) -> str:
    artifact_id = find_text(ElementTree.parse(pom).getroot(), "artifactId")
    if artifact_id is None:
        raise ValueError(f"No artifactId in {pom}")
    return artifact_id


def reactor_modules(root: pathlib.Path = ROOT) -> list[str]:
    """Return every module directory the root POM declares, default and profile modules alike."""
    return sorted(set(find_texts(ElementTree.parse(root / "pom.xml").getroot(), ".//modules/module")))


def resolve_java() -> str:
    """Resolve java from ``$JAVA_HOME/bin`` first, then ``PATH``."""
    java_home = os.environ.get("JAVA_HOME")
    if java_home:
        candidate = pathlib.Path(java_home) / "bin" / ("java.exe" if os.name == "nt" else "java")
        if candidate.is_file():
            return str(candidate)
    found = shutil.which("java")
    if found:
        return found
    raise FileNotFoundError("Could not locate java executable via JAVA_HOME or PATH.")


def run_java(java: str, args: list[str], timeout_s: float) -> subprocess.CompletedProcess[str]:
    """Run ``java`` with ``args`` and return the completed process with UTF-8 decoded output."""
    return subprocess.run(
        [java, *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
        timeout=timeout_s,
    )


def read_java_version(java: str, timeout_s: float = 120.0, runner: JavaRunner | None = None) -> str:
    """Return the version banner reported by ``java -version``."""
    exec_java = run_java if runner is None else runner
    try:
        proc = exec_java(java, ["-version"], timeout_s)
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"java -version timed out after {timeout_s:g}s") from exc
    banner = (proc.stderr or proc.stdout).strip()
    if proc.returncode != 0:
        raise RuntimeError(f"java -version failed with exit code {proc.returncode}: {banner}")
    return banner


def fenced(text: str) -> list[str]:
    """Wrap ``text`` in a Markdown fenced ``text`` block followed by a blank line."""
    return ["```text", text, "```", ""]


def emit_report(report: str, output: pathlib.Path | None, label: str) -> None:
    """Write ``report`` to stdout or ``output`` and append it to ``$GITHUB_STEP_SUMMARY``."""
    if output is None:
        sys.stdout.write(report)
    else:
        resolved = output.resolve()
        resolved.parent.mkdir(parents=True, exist_ok=True)
        resolved.write_text(report, encoding="utf-8")
        print(f"Wrote {label} to {resolved}")
    append_step_summary(report)


def append_step_summary(markdown: str) -> None:
    """Append ``markdown`` to ``$GITHUB_STEP_SUMMARY`` when running under GitHub Actions."""
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    try:
        with open(summary_path, "a", encoding="utf-8") as handle:
            handle.write(markdown)
    except OSError as exc:
        print(f"WARN: failed writing GITHUB_STEP_SUMMARY ({summary_path}): {exc}", file=sys.stderr)
