#!/usr/bin/env python3
"""Verify published Zeta release artifacts, flattened POMs, and Java 17 bytecode."""

from __future__ import annotations

import pathlib
import struct
import sys
from xml.etree import ElementTree
import zipfile

import harness

PUBLISHED_MODULES = ("common", "transport-grpc", "worker")
WORKER_FORBIDDEN_ROOT_RESOURCES = frozenset({"application.yml", "logback-spring.xml"})
INTERNAL_ARTIFACTS = frozenset(
    {
        "zeta-testkit",
        "zeta-benchmark",
        "zeta-integration-tests",
        "zeta-coverage-report",
        "zeta-concurrency-verify",
    }
)
# (jar classifier suffix, the entries that prove the jar is populated, entry-name predicate)
REQUIRED_JARS = (
    ("", ".class entries", lambda name: name.endswith(".class")),
    ("-sources", ".java entries", lambda name: name.endswith(".java")),
    ("-javadoc", "index.html", lambda name: name == "index.html"),
)
MAX_CLASS_MAJOR = 61  # Java 17


def rel_posix(path: pathlib.Path, root: pathlib.Path) -> str:
    return path.relative_to(root).as_posix()


def class_major(header: bytes) -> int | None:
    """Return the class-file major version, or None when ``header`` is not a class-file header."""
    if len(header) < 8:
        return None
    magic, _minor, major = struct.unpack_from(">IHH", header)
    return major if magic == 0xCAFEBABE else None


def published_jars(root: pathlib.Path, version: str, errors: list[str]) -> dict[pathlib.Path, str]:
    """Map each published module's target directory to its jar base name ``<artifactId>-<version>``."""
    jars: dict[pathlib.Path, str] = {}
    for module in PUBLISHED_MODULES:
        try:
            jars[root / module / "target"] = f"{harness.pom_artifact_id(root / module / 'pom.xml')}-{version}"
        except (OSError, ElementTree.ParseError, ValueError) as exc:
            errors.append(f"Cannot read artifactId for {module}: {exc}")
    return jars


def jar_entries(jar: pathlib.Path, root: pathlib.Path, errors: list[str]) -> list[str] | None:
    rel = rel_posix(jar, root)
    if not jar.is_file():
        errors.append(f"Missing release artifact: {rel}")
        return None
    try:
        with zipfile.ZipFile(jar) as zf:
            return zf.namelist()
    except (zipfile.BadZipFile, OSError) as exc:
        errors.append(f"Unreadable release artifact {rel}: {exc}")
        return None


def check_release_artifacts(root: pathlib.Path, jars: dict[pathlib.Path, str], errors: list[str]) -> None:
    verified = 0
    for target, base in jars.items():
        for suffix, proof, accepts in REQUIRED_JARS:
            jar = target / f"{base}{suffix}.jar"
            names = jar_entries(jar, root, errors)
            if names is None:
                continue
            if any(map(accepts, names)):
                verified += 1
            else:
                errors.append(f"No {proof} in {rel_posix(jar, root)}")
    if verified:
        print(f"Verified {verified} release artifacts")


def check_no_test_jars(root: pathlib.Path, errors: list[str]) -> None:
    for module in PUBLISHED_MODULES:
        for jar in sorted((root / module / "target").glob("*-tests.jar")):
            errors.append(f"Unexpected test-jar in release output: {rel_posix(jar, root)}")


def check_no_junit_properties(root: pathlib.Path, modules: list[str], errors: list[str]) -> None:
    """Every jar a reactor module packages, shipped or not, must exclude ``junit-platform.properties``."""
    for module in modules:
        for jar in sorted((root / module / "target").glob("*.jar")):
            try:
                with zipfile.ZipFile(jar) as zf:
                    names = zf.namelist()
            except (zipfile.BadZipFile, OSError):
                continue
            for name in names:
                if name.rsplit("/", 1)[-1] == "junit-platform.properties":
                    errors.append(f"junit-platform.properties leaked into {rel_posix(jar, root)}: {name}")


def check_flattened_pom(pom: pathlib.Path, root: pathlib.Path, errors: list[str]) -> None:
    rel = rel_posix(pom, root)
    if not pom.is_file():
        errors.append(f"Missing flattened POM: {rel}")
        return
    try:
        project = ElementTree.parse(pom).getroot()
    except (ElementTree.ParseError, OSError) as exc:
        errors.append(f"Unreadable flattened POM {rel}: {exc}")
        return
    if harness.find_all(project, ".//modules"):
        errors.append(f"<modules> leaked into {rel}")
    for artifact_id in harness.find_texts(project, ".//artifactId"):
        if artifact_id in INTERNAL_ARTIFACTS:
            errors.append(f"Internal module artifact {artifact_id} leaked into {rel}")
    if "test" in harness.find_texts(project, ".//scope"):
        errors.append(f"test-scoped dependency leaked into {rel}")
    profiles = harness.find_texts(project, ".//profile/id")
    if profiles:
        errors.append(f"Profile(s) leaked into {rel}: {', '.join(profiles)}")
    elif harness.find_all(project, ".//profiles"):
        errors.append(f"<profiles> leaked into {rel}")
    for elem in project.iter():
        text = (elem.text or "").strip()
        if "${" in text:
            errors.append(f"Unresolved property expression in {rel}: {text}")


def check_flattened_poms(root: pathlib.Path, errors: list[str]) -> None:
    targets = [root / "target", *(root / module / "target" for module in PUBLISHED_MODULES)]
    for target in targets:
        check_flattened_pom(target / ".flattened-pom.xml", root, errors)


def check_no_root_worker_defaults(root: pathlib.Path, jars: dict[pathlib.Path, str], errors: list[str]) -> None:
    """The published Worker library JAR must keep standalone defaults out of the classpath root."""
    worker_target = root / "worker" / "target"
    base = jars.get(worker_target)
    if base is None:
        return
    jar = worker_target / f"{base}.jar"
    try:
        with zipfile.ZipFile(jar) as zf:
            names = zf.namelist()
    except (zipfile.BadZipFile, OSError):
        return  # reported by check_release_artifacts
    for name in sorted(names):
        if name in WORKER_FORBIDDEN_ROOT_RESOURCES:
            errors.append(f"Standalone Worker resource leaked into classpath root of {rel_posix(jar, root)}: {name}")


def check_java17_bytecode(root: pathlib.Path, jars: dict[pathlib.Path, str], errors: list[str]) -> None:
    """Check published main jars against Java 17 bytecode."""
    majors: list[tuple[int | None, str]] = []
    for target, base in jars.items():
        jar = target / f"{base}.jar"
        try:
            with zipfile.ZipFile(jar) as zf:
                for name in sorted(zf.namelist()):
                    if name.endswith(".class"):
                        with zf.open(name) as handle:
                            majors.append((class_major(handle.read(8)), f"{rel_posix(jar, root)}: {name}"))
        except (zipfile.BadZipFile, OSError):
            continue  # reported by check_release_artifacts

    checked = [(major, where) for major, where in majors if major is not None]
    if not checked:
        errors.append("No .class files found in published jars")
        return
    for major, where in checked:
        if major > MAX_CLASS_MAJOR:
            errors.append(f"Class major {major} exceeds Java 17 ({MAX_CLASS_MAJOR}) in {where}")
    print(f"Checked {len(checked)} class files against Java 17 (major <= {MAX_CLASS_MAJOR})")


def verify(root: pathlib.Path) -> list[str]:
    try:
        version = harness.pom_version(root / "pom.xml")
        modules = harness.reactor_modules(root)
    except (OSError, ElementTree.ParseError, ValueError) as exc:
        return [f"Cannot read root pom.xml: {exc}"]
    errors: list[str] = []
    jars = published_jars(root, version, errors)
    check_release_artifacts(root, jars, errors)
    check_no_test_jars(root, errors)
    check_no_junit_properties(root, modules, errors)
    check_no_root_worker_defaults(root, jars, errors)
    check_flattened_poms(root, errors)
    check_java17_bytecode(root, jars, errors)
    return errors


def main() -> int:
    errors = verify(harness.ROOT)
    for error in errors:
        print(f"FAIL: {error}", file=sys.stderr)
    if errors:
        return 1
    print("PASS: release artifact, flattened POM, and bytecode checks succeeded.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
