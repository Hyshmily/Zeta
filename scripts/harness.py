"""Shared plumbing for Zeta's harness scripts: repository root, POM queries, Java lookup, CI step summary."""

from __future__ import annotations

import os
import pathlib
import shutil
import sys
import xml.etree.ElementTree as ET

ROOT = pathlib.Path(__file__).resolve().parent.parent


def _any_ns(path: str) -> str:
    """Prefix every tag step of an ElementPath with ``{*}`` so it matches tags in any (or no) namespace."""
    return "/".join(step if step in ("", ".", "..", "*") else "{*}" + step for step in path.split("/"))


def find_all(elem: ET.Element, path: str) -> list[ET.Element]:
    return list(elem.iterfind(_any_ns(path)))


def find_texts(elem: ET.Element, path: str) -> list[str]:
    """Return the stripped, non-blank texts of every element at ``path``."""
    return [text for node in find_all(elem, path) if (text := (node.text or "").strip())]


def find_text(elem: ET.Element, path: str) -> str | None:
    """Return the first stripped, non-blank text at ``path``, or None."""
    return next(iter(find_texts(elem, path)), None)


def pom_version(pom: pathlib.Path) -> str:
    """Return the version ``pom`` declares, or the parent version it inherits when it declares none."""
    project = ET.parse(pom).getroot()
    version = find_text(project, "version") or find_text(project, "parent/version")
    if version is None:
        raise ValueError(f"No project or parent version in {pom}")
    return version


def pom_artifact_id(pom: pathlib.Path) -> str:
    artifact_id = find_text(ET.parse(pom).getroot(), "artifactId")
    if artifact_id is None:
        raise ValueError(f"No artifactId in {pom}")
    return artifact_id


def reactor_modules(root: pathlib.Path = ROOT) -> list[str]:
    """Return every module directory the root POM declares, default and profile modules alike."""
    return sorted(set(find_texts(ET.parse(root / "pom.xml").getroot(), ".//modules/module")))


def resolve_java() -> str:
    """Resolve java from ``$JAVA_HOME/bin`` first, then ``PATH``."""
    java_home = os.environ.get("JAVA_HOME")
    if java_home:
        candidate = pathlib.Path(java_home) / "bin" / ("java.exe" if os.name == "nt" else "java")
        if candidate.is_file():
            return str(candidate)
    if found := shutil.which("java"):
        return found
    raise FileNotFoundError("Could not locate java executable via JAVA_HOME or PATH.")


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
