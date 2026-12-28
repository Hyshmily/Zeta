#!/usr/bin/env python3
"""Unit tests for Zeta's stdlib-only Python harness scripts."""

from __future__ import annotations

import http.server
import io
import os
import pathlib
import socket
import struct
import subprocess
import tempfile
import threading
import time
import unittest
import zipfile
from collections.abc import Callable, Iterable
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

import ci_summary
import harness
import run_accuracy_audit
import run_jol_audit
import verify_helm
import verify_release
import worker_smoke

ARTIFACT_IDS = {"common": "zeta", "transport-grpc": "zeta-transport-grpc", "worker": "zeta-worker"}
UP = '{"status":"UP"}'


def make_class_bytes(major: int) -> bytes:
    return struct.pack(">IHH", 0xCAFEBABE, 0, major) + b"\x00\x01"


def write_jar(path: pathlib.Path, entries: dict[str, bytes]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w") as zf:
        for name, data in entries.items():
            zf.writestr(name, data)


def write_pom(
    path: pathlib.Path,
    artifact_id: str,
    version: str | None = "2.0.0",
    *,
    parent: str | None = None,
    modules: Iterable[str] = (),
    profile_modules: Iterable[str] = (),
) -> None:
    def module_list(names: Iterable[str]) -> str:
        return "<modules>" + "".join(f"<module>{name}</module>" for name in names) + "</modules>"

    parts = []
    if parent:
        parts.append(f"<parent><artifactId>zeta-parent</artifactId><version>{parent}</version></parent>")
    parts.append(f"<artifactId>{artifact_id}</artifactId>")
    if version:
        parts.append(f"<version>{version}</version>")
    if modules:
        parts.append(module_list(modules))
    if profile_modules:
        parts.append(f"<profiles><profile><id>extra</id>{module_list(profile_modules)}</profile></profiles>")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        f'<?xml version="1.0"?>\n<project xmlns="http://maven.apache.org/POM/4.0.0">{"".join(parts)}</project>\n',
        encoding="utf-8",
    )


def write_flattened_pom(root: pathlib.Path, module: str, artifact_id: str, body_extra: str = "") -> None:
    pom = root / module / "target" / ".flattened-pom.xml"
    pom.parent.mkdir(parents=True, exist_ok=True)
    pom.write_text(
        f"""<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <artifactId>{artifact_id}</artifactId>
  <version>2.0.0</version>
  <dependencies>
    <dependency>
      <artifactId>caffeine</artifactId>
      <version>3.2.4</version>
    </dependency>
  </dependencies>
{body_extra}</project>
""",
        encoding="utf-8",
    )


def create_valid_release_tree(root: pathlib.Path) -> None:
    write_pom(root / "pom.xml", "zeta-parent", modules=["common", "transport-grpc", "worker"])
    write_flattened_pom(root, "", "zeta-parent")
    for module, artifact_id in ARTIFACT_IDS.items():
        write_pom(root / module / "pom.xml", artifact_id, version=None, parent="2.0.0")
        target = root / module / "target"
        base = f"{artifact_id}-2.0.0"
        write_jar(target / f"{base}.jar", {"META-INF/MANIFEST.MF": b"x", "a/Demo.class": make_class_bytes(61)})
        write_jar(target / f"{base}-sources.jar", {"a/Demo.java": b"class Demo {}"})
        write_jar(target / f"{base}-javadoc.jar", {"index.html": b"<html></html>"})
        write_flattened_pom(root, module, artifact_id)


class TempRootTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = pathlib.Path(self.enterContext(tempfile.TemporaryDirectory()))


class HarnessTest(TempRootTest):
    def test_pom_version_prefers_own_version_over_parent(self) -> None:
        write_pom(self.root / "own.xml", "a", version="2.5.0", parent="2.0.0")
        write_pom(self.root / "inherited.xml", "a", version=None, parent="2.0.0")
        write_pom(self.root / "none.xml", "a", version=None)
        self.assertEqual(harness.pom_version(self.root / "own.xml"), "2.5.0")
        self.assertEqual(harness.pom_version(self.root / "inherited.xml"), "2.0.0")
        with self.assertRaises(ValueError):
            harness.pom_version(self.root / "none.xml")

    def test_reactor_modules_include_profile_modules(self) -> None:
        write_pom(self.root / "pom.xml", "p", modules=["common", "worker"], profile_modules=["testing/extra", "common"])
        self.assertEqual(harness.reactor_modules(self.root), ["common", "testing/extra", "worker"])

    def test_resolve_java_prefers_java_home_and_falls_back_to_path(self) -> None:
        java_bin = self.root / "jdk" / "bin" / ("java.exe" if os.name == "nt" else "java")
        java_bin.parent.mkdir(parents=True)
        java_bin.write_bytes(b"")
        with mock.patch.dict(os.environ, {"JAVA_HOME": str(self.root / "jdk")}):
            self.assertEqual(harness.resolve_java(), str(java_bin))
        with (
            mock.patch.dict(os.environ, {"JAVA_HOME": str(self.root / "missing")}),
            mock.patch.object(harness.shutil, "which", return_value="/usr/bin/java"),
        ):
            self.assertEqual(harness.resolve_java(), "/usr/bin/java")
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(harness.shutil, "which", return_value=None):
            with self.assertRaises(FileNotFoundError):
                harness.resolve_java()

    def test_emit_report_writes_stdout_or_file_and_appends_step_summary(self) -> None:
        summary_file = self.root / "summary.md"
        with mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(summary_file)}):
            out = io.StringIO()
            with redirect_stdout(out):
                harness.emit_report("# Report 1\n", None, "demo report")
            self.assertEqual(out.getvalue(), "# Report 1\n")

            target = self.root / "nested" / "report.md"
            file_out = io.StringIO()
            with redirect_stdout(file_out):
                harness.emit_report("# Report 2\n", target, "demo report")
            self.assertEqual(target.read_text(encoding="utf-8"), "# Report 2\n")
            self.assertIn("Wrote demo report to", file_out.getvalue())

        self.assertEqual(summary_file.read_text(encoding="utf-8"), "# Report 1\n# Report 2\n")

    def test_append_step_summary_warns_on_os_error(self) -> None:
        directory = self.root / "is-a-dir"
        directory.mkdir()
        err = io.StringIO()
        with mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(directory)}), redirect_stderr(err):
            harness.append_step_summary("# Ignored\n")
        self.assertIn("WARN: failed writing GITHUB_STEP_SUMMARY", err.getvalue())

    def test_read_java_version_uses_custom_runner(self) -> None:
        seen: list[tuple[str, list[str], float]] = []

        def fake_runner(java: str, args: list[str], timeout_s: float) -> subprocess.CompletedProcess[str]:
            seen.append((java, args, timeout_s))
            return subprocess.CompletedProcess([java, *args], 0, stdout="", stderr='openjdk version "21.0.8"\n')

        self.assertEqual(harness.read_java_version("my-java", 15.0, runner=fake_runner), 'openjdk version "21.0.8"')
        self.assertEqual(seen, [("my-java", ["-version"], 15.0)])


class VerifyReleaseTest(TempRootTest):
    def setUp(self) -> None:
        super().setUp()
        create_valid_release_tree(self.root)

    def verify(self) -> tuple[list[str], str]:
        out = io.StringIO()
        with redirect_stdout(out):
            errors = verify_release.verify(self.root)
        return errors, out.getvalue()

    def test_valid_release_passes(self) -> None:
        errors, out = self.verify()
        self.assertEqual(errors, [])
        self.assertIn("Verified 9 release artifacts", out)
        self.assertIn("Checked 3 class files", out)

    def test_rejects_test_jar(self) -> None:
        write_jar(self.root / "common" / "target" / "zeta-2.0.0-tests.jar", {"a/T.class": make_class_bytes(61)})
        errors, _ = self.verify()
        self.assertEqual(errors, ["Unexpected test-jar in release output: common/target/zeta-2.0.0-tests.jar"])

    def test_rejects_junit_properties_in_any_reactor_jar_only(self) -> None:
        write_jar(self.root / "common" / "target" / "leak-root.jar", {"junit-platform.properties": b"a=b"})
        write_jar(self.root / "worker" / "target" / "leak-nested.jar", {"META-INF/junit-platform.properties": b"a=b"})
        write_jar(self.root / "common" / "target" / "unrelated.jar", {"custom-junit-platform.properties": b"a=b"})
        (self.root / "worker" / "target" / "not-a-zip.jar").write_bytes(b"plain text")
        write_jar(self.root / "sandbox" / "target" / "outside.jar", {"junit-platform.properties": b"a=b"})
        errors, _ = self.verify()
        self.assertEqual(len(errors), 2, errors)
        self.assertTrue(any("common/target/leak-root.jar" in err for err in errors))
        self.assertTrue(any("worker/target/leak-nested.jar" in err for err in errors))

    def test_rejects_missing_empty_and_corrupt_release_artifacts(self) -> None:
        (self.root / "common" / "target" / "zeta-2.0.0-sources.jar").unlink()
        (self.root / "common" / "target" / "zeta-2.0.0.jar").write_bytes(b"")
        (self.root / "transport-grpc" / "target" / "zeta-transport-grpc-2.0.0-javadoc.jar").write_bytes(b"not a zip")
        errors, out = self.verify()
        joined = "\n".join(errors)
        self.assertIn("Missing release artifact: common/target/zeta-2.0.0-sources.jar", joined)
        self.assertIn("Unreadable release artifact common/target/zeta-2.0.0.jar", joined)
        self.assertIn("Unreadable release artifact transport-grpc/target/zeta-transport-grpc-2.0.0-javadoc.jar", joined)
        self.assertIn("Verified 6 release artifacts", out)

    def test_rejects_jars_missing_required_entries(self) -> None:
        target = self.root / "transport-grpc" / "target"
        write_jar(self.root / "common" / "target" / "zeta-2.0.0.jar", {"META-INF/MANIFEST.MF": b"x"})
        write_jar(target / "zeta-transport-grpc-2.0.0-sources.jar", {"a.txt": b"x"})
        write_jar(target / "zeta-transport-grpc-2.0.0-javadoc.jar", {"a/Demo.html": b"<html></html>"})
        errors, out = self.verify()
        joined = "\n".join(errors)
        self.assertIn("No .class entries in common/target/zeta-2.0.0.jar", joined)
        self.assertIn("No .java entries in transport-grpc/target/zeta-transport-grpc-2.0.0-sources.jar", joined)
        self.assertIn("No index.html in transport-grpc/target/zeta-transport-grpc-2.0.0-javadoc.jar", joined)
        self.assertIn("Verified 6 release artifacts", out, "a jar failing its content check is not verified")

    def test_rejects_root_worker_defaults_in_worker_jar(self) -> None:
        write_jar(
            self.root / "worker" / "target" / "zeta-worker-2.0.0.jar",
            {
                "a/Demo.class": make_class_bytes(61),
                "META-INF/zeta-worker/application.yml": b"zeta: {}",
                "META-INF/zeta-worker/logback-spring.xml": b"<configuration/>",
            },
        )
        self.assertEqual(self.verify()[0], [])

        write_jar(
            self.root / "worker" / "target" / "zeta-worker-2.0.0.jar",
            {
                "a/Demo.class": make_class_bytes(61),
                "application.yml": b"zeta: {}",
                "logback-spring.xml": b"<configuration/>",
            },
        )
        errors, _ = self.verify()
        self.assertEqual(
            errors,
            [
                "Standalone Worker resource leaked into classpath root of worker/target/zeta-worker-2.0.0.jar: application.yml",
                "Standalone Worker resource leaked into classpath root of worker/target/zeta-worker-2.0.0.jar: logback-spring.xml",
            ],
        )

    def test_flattened_pom_rejects_internal_artifacts_modules_test_scope_properties_and_dev_profiles(self) -> None:
        write_flattened_pom(
            self.root,
            "",
            "zeta-parent",
            body_extra="""  <modules><module>common</module></modules>
  <dependencies>
    <dependency>
      <artifactId>zeta-testkit</artifactId>
      <version>${project.version}</version>
      <scope>test</scope>
    </dependency>
  </dependencies>
  <profiles><profile><id>mutation</id></profile></profiles>
""",
        )
        errors, _ = self.verify()
        rel = "target/.flattened-pom.xml"
        self.assertEqual(
            sorted(errors),
            sorted(
                [
                    f"<modules> leaked into {rel}",
                    f"Internal module artifact zeta-testkit leaked into {rel}",
                    f"test-scoped dependency leaked into {rel}",
                    f"Profile(s) leaked into {rel}: mutation",
                    f"Unresolved property expression in {rel}: ${{project.version}}",
                ]
            ),
        )

    def test_missing_flattened_poms_reported(self) -> None:
        (self.root / "target" / ".flattened-pom.xml").unlink()
        (self.root / "common" / "target" / ".flattened-pom.xml").unlink()
        errors, _ = self.verify()
        self.assertEqual(
            errors,
            ["Missing flattened POM: target/.flattened-pom.xml", "Missing flattened POM: common/target/.flattened-pom.xml"],
        )

    def test_rejects_post_java17_bytecode_in_published_jars(self) -> None:
        classes = {
            "META-INF/MANIFEST.MF": b"x",
            "a/Demo.class": make_class_bytes(61),
            "a/Java21.class": make_class_bytes(65),
            "a/Short.class": b"\x01\x02",
            "a/Fake.class": struct.pack(">IHH", 0xDEADBEEF, 0, 99),
        }
        write_jar(self.root / "common" / "target" / "zeta-2.0.0.jar", classes)
        write_jar(
            self.root / "worker" / "target" / "zeta-worker-2.0.0.jar",
            {
                "a/WorkerDemo.class": make_class_bytes(61),
                "a/Worker21.class": make_class_bytes(65),
            },
        )
        errors, out = self.verify()
        self.assertEqual(len(errors), 2, errors)
        self.assertTrue(any("common/target/zeta-2.0.0.jar: a/Java21.class" in err and "major 65" in err for err in errors))
        self.assertTrue(any("worker/target/zeta-worker-2.0.0.jar: a/Worker21.class" in err for err in errors))
        self.assertIn("Checked 5 class files", out)

    def test_empty_build_output_reports_every_missing_artifact(self) -> None:
        for target in ("target", "common/target", "transport-grpc/target", "worker/target"):
            for path in (self.root / target).iterdir():
                path.unlink()
        errors, _ = self.verify()
        self.assertEqual(sum(err.startswith("Missing release artifact") for err in errors), 9)
        self.assertEqual(sum(err.startswith("Missing flattened POM") for err in errors), 4)
        self.assertIn("No .class files found in published jars", errors)

    def test_unreadable_root_pom_is_the_only_error(self) -> None:
        (self.root / "pom.xml").unlink()
        errors, _ = self.verify()
        self.assertEqual(len(errors), 1)
        self.assertTrue(errors[0].startswith("Cannot read root pom.xml"))

    def test_flattened_pom_rejects_unreadable_xml_and_empty_profiles_tag(self) -> None:
        (self.root / "common" / "target" / ".flattened-pom.xml").write_text("<project", encoding="utf-8")
        write_flattened_pom(self.root, "transport-grpc", "zeta-transport-grpc", body_extra="  <profiles/>\n")
        errors, _ = self.verify()
        self.assertTrue(any("Unreadable flattened POM common/target/.flattened-pom.xml" in err for err in errors))
        self.assertIn("<profiles> leaked into transport-grpc/target/.flattened-pom.xml", errors)

    def test_published_jars_reports_unreadable_module_pom(self) -> None:
        (self.root / "common" / "pom.xml").unlink()
        errors, _ = self.verify()
        self.assertTrue(any("Cannot read artifactId for common:" in err for err in errors))

    def test_main_returns_exit_code_for_verify_result(self) -> None:
        out, err = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(verify_release, "verify", return_value=[]),
            redirect_stdout(out),
            redirect_stderr(err),
        ):
            self.assertEqual(verify_release.main(), 0)
        self.assertIn("PASS:", out.getvalue())

        out, err = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(verify_release, "verify", return_value=["boom"]),
            redirect_stdout(out),
            redirect_stderr(err),
        ):
            self.assertEqual(verify_release.main(), 1)
        self.assertIn("FAIL: boom", err.getvalue())


def write_surefire_report(directory: pathlib.Path, name: str, tests: int, failures=0, errors=0, skipped=0) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / name).write_text(
        f'<testsuite tests="{tests}" failures="{failures}" errors="{errors}" skipped="{skipped}"/>', encoding="utf-8"
    )


def write_jacoco_report(directory: pathlib.Path, line: tuple[int, int], branch: tuple[int, int]) -> None:
    """Write report-level counters as (missed, covered) pairs, plus a nested counter that must be ignored."""
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "jacoco.xml").write_text(
        f"""<report name="module">
  <package name="a"><counter type="LINE" missed="999" covered="999"/></package>
  <counter type="LINE" missed="{line[0]}" covered="{line[1]}"/>
  <counter type="BRANCH" missed="{branch[0]}" covered="{branch[1]}"/>
</report>""",
        encoding="utf-8",
    )


def summary(line: tuple[int, int], branch: tuple[int, int]) -> ci_summary.ModuleSummary:
    return ci_summary.ModuleSummary(
        line_missed=line[0], line_covered=line[1], branch_missed=branch[0], branch_covered=branch[1]
    )


class CiSummaryTest(TempRootTest):
    def test_collects_surefire_failsafe_and_jacoco_per_module(self) -> None:
        write_pom(self.root / "pom.xml", "p", modules=["alpha", "beta"])
        alpha = self.root / "alpha" / "target"
        beta = self.root / "beta" / "target"
        write_surefire_report(alpha / "surefire-reports", "TEST-One.xml", 10, failures=1, skipped=2)
        write_surefire_report(alpha / "surefire-reports", "TEST-Two.xml", 5, errors=1)
        write_surefire_report(alpha / "failsafe-reports", "TEST-LoopbackIT.xml", 4, skipped=1)
        write_surefire_report(beta / "surefire-reports", "TEST-Only.xml", 3, skipped=1)
        write_jacoco_report(alpha / "site" / "jacoco", line=(25, 75), branch=(10, 10))

        md = ci_summary.render_markdown(ci_summary.collect_modules(self.root))
        self.assertIn("| `alpha` | 19 | 1 | 1 | 3 | 75.0% | 50.0% |", md)
        self.assertIn("| `beta` | 3 | 0 | 0 | 1 | N/A | N/A |", md)
        self.assertIn("| **Total** | **22** | **1** | **1** | **4** | **75.0%** | **50.0%** |", md)
        self.assertNotIn(ci_summary.AGGREGATE_LABEL, md)

    def test_only_reactor_modules_are_collected(self) -> None:
        write_pom(self.root / "pom.xml", "p", modules=["common"], profile_modules=["testing/extra"])
        write_surefire_report(self.root / "common" / "target" / "surefire-reports", "TEST-C.xml", 4)
        write_surefire_report(self.root / "testing" / "extra" / "target" / "surefire-reports", "TEST-E.xml", 2)
        write_surefire_report(self.root / "sandbox" / "target" / "surefire-reports", "TEST-S.xml", 99)
        write_surefire_report(self.root / "target" / "surefire-reports", "TEST-Root.xml", 77)
        modules = ci_summary.collect_modules(self.root)
        self.assertEqual({name: item.tests for name, item in modules.items()}, {"common": 4, "testing/extra": 2})

    def test_aggregate_jacoco_is_rendered_but_not_a_module(self) -> None:
        write_pom(self.root / "pom.xml", "p", modules=["testing/coverage-report"])
        aggregate_dir = self.root / "testing" / "coverage-report" / "target" / "site" / "jacoco-aggregate"
        write_jacoco_report(aggregate_dir, line=(1712, 14531), branch=(2048, 7582))

        modules = ci_summary.collect_modules(self.root)
        self.assertEqual(modules, {}, "jacoco-aggregate must not be treated as a per-module report")
        aggregate = ci_summary.collect_aggregate(self.root)
        self.assertIsNotNone(aggregate)
        assert aggregate is not None
        md = ci_summary.render_markdown(modules, aggregate)
        self.assertIn("| _none_ | 0 | 0 | 0 | 0 | N/A | N/A |", md)
        self.assertIn("| **Aggregate (incl. ITs)** | — | — | — | — | **89.5%** | **78.7%** |", md)

    def test_check_aggregate_floor(self) -> None:
        self.assertEqual(ci_summary.check_aggregate_floor(summary(line=(1050, 8950), branch=(2130, 7870))), [])
        violations = ci_summary.check_aggregate_floor(summary(line=(2000, 8000), branch=(3000, 7000)))
        self.assertEqual(len(violations), 2)
        self.assertTrue(any("LINE" in item and "80.00%" in item for item in violations))
        self.assertTrue(any("BRANCH" in item and "70.00%" in item for item in violations))
        missing_branch = ci_summary.check_aggregate_floor(summary(line=(100, 900), branch=(0, 0)))
        self.assertEqual(len(missing_branch), 1)
        self.assertIn("BRANCH", missing_branch[0])
        self.assertIn("missing or empty", missing_branch[0])

    def test_unreadable_xml_warns_and_continues(self) -> None:
        write_pom(self.root / "pom.xml", "p", modules=["mod"])
        surefire = self.root / "mod" / "target" / "surefire-reports"
        jacoco = self.root / "mod" / "target" / "site" / "jacoco"
        write_surefire_report(surefire, "TEST-Good.xml", 4)
        (surefire / "TEST-Bad.xml").write_text("<testsuite", encoding="utf-8")
        jacoco.mkdir(parents=True)
        (jacoco / "jacoco.xml").write_text("<report", encoding="utf-8")

        err = io.StringIO()
        with redirect_stderr(err):
            modules = ci_summary.collect_modules(self.root)
        self.assertEqual(modules["mod"].tests, 4)
        self.assertIsNone(modules["mod"].line)
        self.assertIn("TEST-Bad.xml", err.getvalue())
        self.assertIn("jacoco.xml", err.getvalue())

    def test_main_appends_to_github_step_summary(self) -> None:
        summary_file = self.root / "summary.md"
        summary_file.write_text("# Header\n", encoding="utf-8")
        modules = {"common": ci_summary.ModuleSummary(tests=7, line_covered=9, line_missed=1)}
        out = io.StringIO()
        with (
            mock.patch.object(ci_summary, "collect_modules", return_value=modules),
            mock.patch.object(ci_summary, "collect_aggregate", return_value=None),
            mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(summary_file)}),
            redirect_stdout(out),
        ):
            self.assertEqual(ci_summary.main([]), 0)
        content = summary_file.read_text(encoding="utf-8")
        self.assertTrue(content.startswith("# Header\n### Test & Coverage Summary"))
        self.assertIn("| `common` | 7 | 0 | 0 | 0 | 90.0% | N/A |", content)
        self.assertIn("### Test & Coverage Summary", out.getvalue())

    def test_main_enforce_aggregate_fails_below_floor_or_when_missing(self) -> None:
        cases = (
            (summary(line=(2000, 8000), branch=(3000, 7000)), 1, "FAIL: Aggregate LINE coverage"),
            (summary(line=(1000, 9000), branch=(2000, 8000)), 0, "PASS: aggregate coverage meets floors"),
            (None, 1, "is missing, unreadable or empty"),
        )
        for aggregate, code, message in cases:
            with self.subTest(expected=message):
                out = io.StringIO()
                with (
                    mock.patch.object(ci_summary, "collect_modules", return_value={}),
                    mock.patch.object(ci_summary, "collect_aggregate", return_value=aggregate),
                    mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": ""}),
                    redirect_stdout(out),
                    redirect_stderr(out),
                ):
                    self.assertEqual(ci_summary.main(["--enforce-aggregate"]), code)
                self.assertIn(message, out.getvalue())

    def test_parse_int_handles_invalid_and_collect_aggregate_ignores_empty_report(self) -> None:
        self.assertEqual(ci_summary.parse_int("not-a-number"), 0)
        self.assertEqual(ci_summary.parse_int(None), 0)
        aggregate_dir = self.root / "testing" / "coverage-report" / "target" / "site" / "jacoco-aggregate"
        write_jacoco_report(aggregate_dir, line=(0, 0), branch=(0, 0))
        self.assertIsNone(ci_summary.collect_aggregate(self.root))


class _HealthHandler(http.server.BaseHTTPRequestHandler):
    responses: list[tuple[int, str]] = []
    paths: list[str] = []
    lock = threading.Lock()

    def _reply(self, status: int, body: str) -> None:
        data = body.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:  # noqa: N802
        with self.lock:
            self.paths.append(self.path)
            status, body = self.responses[min(len(self.paths), len(self.responses)) - 1]
        self._reply(status, body)

    def do_POST(self) -> None:  # noqa: N802
        with self.lock:
            self.paths.append(f"POST {self.path}")
        self._reply(200, '{"message":"Shutting down, bye..."}')

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        return


class _FakeProc:
    def __init__(self, code: int | None):
        self.code = code
        self.polls = 0

    def poll(self) -> int | None:
        self.polls += 1
        return self.code


def deadline(seconds: float) -> float:
    return time.monotonic() + seconds


class WorkerSmokeTest(TempRootTest):
    def serve(self, responses: list[tuple[int, str]]) -> tuple[list[str], int]:
        """Serve ``responses`` in order (repeating the last); return the live list of requested paths and the port."""
        paths: list[str] = []
        handler = type("_Stub", (_HealthHandler,), {"responses": responses, "paths": paths, "lock": threading.Lock()})
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return paths, int(server.server_address[1])

    def test_fatal_error_regex_and_assertion(self) -> None:
        fatal_lines = [
            "2026-01-01 ERROR main Application run failed",
            "2026-01-01 ERROR main Failed to start bean 'grpcServer'",
            "2026-01-01 ERROR main Caused by: BeanCreationException: boom",
            "2026-01-01 ERROR main java.net.BindException: Address already in use",
            "2026-01-01 ERROR main java.lang.UnsupportedClassVersionError: class file version 65.0",
            "2026-01-01 ERROR main java.lang.NoClassDefFoundError: io/grpc/Server",
            "2026-01-01 ERROR main UnsatisfiedDependencyException: missing bean",
            "2026-01-01 ERROR main PortInUseException: port 9090",
            "2026-01-01 ERROR main java.lang.OutOfMemoryError: Java heap space",
            "2026-01-01 ERROR main Error starting ApplicationContext. To display the condition evaluation report",
        ]
        for line in fatal_lines:
            with self.subTest(line=line):
                with self.assertRaises(AssertionError) as ctx:
                    worker_smoke.assert_no_fatal_errors(line)
                self.assertIn(line, str(ctx.exception))

        worker_smoke.assert_no_fatal_errors(
            "2026-01-01 INFO main Started WorkerApplication\n"
            "2026-01-01 WARN main BeanCreationException suppressed during retry\n"
            "2026-01-01 ERROR worker transient stream reset"
        )

    def test_locate_worker_jar_resolves_exact_pom_version(self) -> None:
        target = self.root / "worker" / "target"
        target.mkdir(parents=True)
        write_pom(self.root / "worker" / "pom.xml", "zeta-worker", version=None, parent="2.10.0")
        (target / "zeta-worker-2.9.0-exec.jar").write_bytes(b"old")
        (target / "zeta-worker-2.10.0.jar").write_bytes(b"non-exec")
        with self.assertRaises(FileNotFoundError) as ctx:
            worker_smoke.locate_worker_jar(self.root)
        self.assertIn("zeta-worker-2.10.0-exec.jar", str(ctx.exception))

        exact = target / "zeta-worker-2.10.0-exec.jar"
        exact.write_bytes(b"new")
        self.assertEqual(worker_smoke.locate_worker_jar(self.root), exact)

    def test_wait_for_up_bypasses_proxy(self) -> None:
        _, port = self.serve([(200, UP)])
        with mock.patch.dict(os.environ, {"HTTP_PROXY": "http://127.0.0.1:1", "http_proxy": "http://127.0.0.1:1"}):
            self.assertEqual(worker_smoke.wait_for_up(port, worker_smoke.LIVENESS, deadline(2.0)), UP)

    def test_wait_for_up_retries_503_and_down_until_up(self) -> None:
        responses = [(503, '{"status":"OUT_OF_SERVICE"}'), (200, '{"status":"DOWN"}'), (200, UP)]
        paths, port = self.serve(responses)
        self.assertEqual(worker_smoke.wait_for_up(port, worker_smoke.READINESS, deadline(3.0)), UP)
        self.assertEqual(paths, [worker_smoke.READINESS] * 3)

    def test_wait_for_up_times_out_on_down_and_503(self) -> None:
        _, down_port = self.serve([(200, '{"status":"DOWN","components":{"disk":{"status":"UP"}}}')])
        with self.assertRaises(TimeoutError) as down_ctx:
            worker_smoke.wait_for_up(down_port, worker_smoke.LIVENESS, deadline(0.35))
        self.assertIn("status=200", str(down_ctx.exception))
        self.assertIn("DOWN", str(down_ctx.exception))

        _, err_port = self.serve([(503, '{"status":"OUT_OF_SERVICE"}')])
        with self.assertRaises(TimeoutError) as err_ctx:
            worker_smoke.wait_for_up(err_port, worker_smoke.LIVENESS, deadline(0.35))
        self.assertIn("503", str(err_ctx.exception))

    def test_request_graceful_stop_uses_shutdown_endpoint_on_windows_and_sigterm_on_posix(self) -> None:
        paths, port = self.serve([(200, UP)])
        proc = mock.Mock()
        with mock.patch.object(worker_smoke.os, "name", "nt"):
            self.assertEqual(worker_smoke.request_graceful_stop(proc, port), "POST /actuator/shutdown")
        self.assertEqual(paths, ["POST /actuator/shutdown"])
        proc.send_signal.assert_not_called()

        with mock.patch.object(worker_smoke.os, "name", "posix"):
            self.assertEqual(worker_smoke.request_graceful_stop(proc, port), "SIGTERM")
        proc.send_signal.assert_called_once_with(worker_smoke.signal.SIGTERM)

    def test_wait_for_startup_probes_liveness_then_readiness_then_grpc(self) -> None:
        paths, port = self.serve([(200, UP)])
        worker_smoke.wait_for_startup(port, port, 3.0, _FakeProc(None).poll)
        self.assertEqual(paths, [worker_smoke.LIVENESS, worker_smoke.READINESS])

    def test_wait_fails_fast_when_worker_already_exited(self) -> None:
        proc = _FakeProc(1)
        started = time.monotonic()
        with self.assertRaises(RuntimeError) as ctx:
            worker_smoke.wait_for_startup(1, 1, 10.0, proc.poll)
        self.assertLess(time.monotonic() - started, 5.0, "a dead Worker must not wait out the startup deadline")
        self.assertIn("exited early with code 1", str(ctx.exception))
        self.assertEqual(proc.polls, 1)
        with self.assertRaises(RuntimeError):
            worker_smoke.wait_for_tcp(1, deadline(10.0), _FakeProc(137).poll)

    def test_wait_for_tcp_accepts_listening_socket_and_times_out_when_closed(self) -> None:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
            server.bind(("127.0.0.1", 0))
            server.listen(1)
            worker_smoke.wait_for_tcp(int(server.getsockname()[1]), deadline(2.0))

        (closed_port,) = worker_smoke.free_ports(1)
        with self.assertRaises(TimeoutError) as ctx:
            worker_smoke.wait_for_tcp(closed_port, deadline(0.35))
        self.assertIn("TCP probe", str(ctx.exception))

    def test_stop_exit_codes_do_not_accept_masked_code_1(self) -> None:
        codes = worker_smoke.allowed_stop_exit_codes()
        expected = {0, 143} if os.name == "nt" else {0, 143, -15}
        self.assertEqual(codes, expected)
        self.assertNotIn(1, codes)

    def test_docker_failure_surfaces_captured_output(self) -> None:
        failed = subprocess.CompletedProcess(["docker"], 1, stdout="step 3/7\n", stderr="COPY failed: no jar\n")
        with mock.patch.object(worker_smoke.subprocess, "run", return_value=failed):
            with self.assertRaises(RuntimeError) as ctx:
                worker_smoke.docker("build", "-t", "img", "worker")
            self.assertIsNotNone(worker_smoke.docker("logs", "c", check=False))
        self.assertIn("docker build -t img worker failed with exit code 1", str(ctx.exception))
        self.assertIn("COPY failed: no jar", str(ctx.exception))

    def test_docker_mode_rejects_sigkill_exit_code_and_dumps_logs(self) -> None:
        def fake_docker(*args: str, **_kwargs: object) -> subprocess.CompletedProcess[str]:
            stdout = {"inspect": "exited 137\n", "logs": "worker log line\n", "exec": "zeta\n"}.get(args[0], "")
            return subprocess.CompletedProcess(["docker", *args], 0, stdout=stdout, stderr="")

        err = io.StringIO()
        with (
            mock.patch.object(worker_smoke, "docker", side_effect=fake_docker) as docker_mock,
            mock.patch.object(worker_smoke, "wait_for_startup"),
            redirect_stdout(io.StringIO()),
            redirect_stderr(err),
        ):
            with self.assertRaises(AssertionError) as ctx:
                worker_smoke.run_docker_mode(self.root, "img:test", 5.0, 15.0, remove_image=True)
        self.assertIn("137", str(ctx.exception))
        self.assertIn("worker log line", err.getvalue())
        commands = [call.args[0] for call in docker_mock.call_args_list]
        self.assertEqual(commands[-2:], ["rm", "rmi"])

    def test_docker_mode_fails_fast_when_container_crashes_during_startup(self) -> None:
        def fake_docker(*args: str, **_kwargs: object) -> subprocess.CompletedProcess[str]:
            stdout = {"inspect": "exited 1\n", "logs": "crashed during startup\n"}.get(args[0], "")
            return subprocess.CompletedProcess(["docker", *args], 0, stdout=stdout, stderr="")

        err = io.StringIO()
        started = time.monotonic()
        with (
            mock.patch.object(worker_smoke, "docker", side_effect=fake_docker),
            redirect_stdout(io.StringIO()),
            redirect_stderr(err),
        ):
            with self.assertRaises(RuntimeError) as ctx:
                worker_smoke.run_docker_mode(self.root, "img:test", 30.0, 15.0, remove_image=False)
        self.assertLess(time.monotonic() - started, 5.0)
        self.assertIn("exited early with code 1", str(ctx.exception))
        self.assertIn("crashed during startup", err.getvalue())

    def test_parse_host_port_supports_ipv4_hostname_and_ipv6(self) -> None:
        self.assertEqual(worker_smoke.parse_host_port("worker-1:9090"), ("worker-1", 9090))
        self.assertEqual(worker_smoke.parse_host_port("[::1]:9090"), ("::1", 9090))
        for bad in ("worker-1", "worker-1:0", "worker-1:70000", "[::1]", ":9090"):
            with self.subTest(addr=bad), self.assertRaises(ValueError):
                worker_smoke.parse_host_port(bad)

    def test_verify_mode_checks_health_metrics_and_grpc(self) -> None:
        metrics = "# TYPE zeta_worker_sessions_active gauge\nzeta_worker_sessions_active 0\n"
        paths, port = self.serve([(200, UP), (200, UP), (200, metrics)])
        out = io.StringIO()
        with redirect_stdout(out):
            worker_smoke.run_verify_mode(f"http://127.0.0.1:{port}", f"127.0.0.1:{port}", 3.0)
        self.assertEqual(paths, [worker_smoke.LIVENESS, worker_smoke.READINESS, worker_smoke.PROMETHEUS])
        self.assertIn("[smoke:verify]", out.getvalue())

    def test_verify_mode_rejects_missing_zeta_worker_metrics_and_bad_url(self) -> None:
        _, port = self.serve([(200, UP), (200, UP), (200, "jvm_threads_live 10\n")])
        with self.assertRaises(TimeoutError) as ctx:
            worker_smoke.run_verify_mode(f"http://127.0.0.1:{port}", f"127.0.0.1:{port}", 0.35)
        self.assertIn("zeta_worker", str(ctx.exception))
        with self.assertRaises(ValueError):
            worker_smoke.run_verify_mode("ftp://127.0.0.1:8080", "127.0.0.1:9090", 1.0)
        with self.assertRaises(ValueError):
            worker_smoke.run_verify_mode("http://127.0.0.1:8080", "bad-grpc-addr", 1.0)

    def test_wait_for_up_rejects_non_json_body_and_shutdown_rejects_non_200(self) -> None:
        _, bad_json_port = self.serve([(200, "not-json")])
        with self.assertRaises(TimeoutError):
            worker_smoke.wait_for_up(bad_json_port, worker_smoke.LIVENESS, deadline(0.35))

        resp = mock.MagicMock()
        resp.__enter__.return_value = mock.Mock(status=204)
        opener = mock.Mock()
        opener.open.return_value = resp
        with (
            mock.patch.object(worker_smoke.os, "name", "nt"),
            mock.patch.object(worker_smoke, "_http_opener", return_value=opener),
        ):
            with self.assertRaises(AssertionError) as ctx:
                worker_smoke.request_graceful_stop(mock.Mock(), 8080)
        self.assertIn("returned HTTP 204", str(ctx.exception))

    def test_docker_mode_rejects_unexpected_container_user(self) -> None:
        def fake_docker(*args: str, **_kwargs: object) -> subprocess.CompletedProcess[str]:
            stdout = {"inspect": "running 0\n", "logs": "ok\n", "exec": "root\n"}.get(args[0], "")
            return subprocess.CompletedProcess(["docker", *args], 0, stdout=stdout, stderr="")

        with (
            mock.patch.object(worker_smoke, "docker", side_effect=fake_docker),
            mock.patch.object(worker_smoke, "wait_for_startup"),
            redirect_stdout(io.StringIO()),
            redirect_stderr(io.StringIO()),
        ):
            with self.assertRaises(AssertionError) as ctx:
                worker_smoke.run_docker_mode(self.root, "img:test", 5.0, 15.0, remove_image=False)
        self.assertIn("Expected container user 'zeta'", str(ctx.exception))


class RunJolAuditTest(TempRootTest):
    def setUp(self) -> None:
        super().setUp()
        # platform.system()/version() shell out on Windows; keep the mocked subprocess.run for Java only.
        for name in ("system", "release", "version", "machine"):
            self.enterContext(mock.patch.object(run_jol_audit.platform, name, return_value="test"))
        self.enterContext(mock.patch.object(harness, "resolve_java", return_value="java"))
        self.jar = self.root / "benchmarks.jar"
        self.jar.write_bytes(b"jar")
        self.output = self.root / "nested" / "jol.md"

    def run_main(self, fake_run: Callable[..., subprocess.CompletedProcess[str]], *extra: str) -> tuple[int, str]:
        err = io.StringIO()
        with (
            mock.patch.object(run_jol_audit, "read_java_version", return_value='openjdk version "21.0.2"'),
            mock.patch.object(run_jol_audit.subprocess, "run", side_effect=fake_run),
            mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(self.root / "step-summary.md")}),
            redirect_stdout(io.StringIO()),
            redirect_stderr(err),
        ):
            code = run_jol_audit.main(["--jar", str(self.jar), "--output", str(self.output), *extra])
        return code, err.getvalue()

    def test_main_writes_markdown_report_to_output_and_step_summary(self) -> None:
        flags: list[str] = []

        def fake_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            flag = cmd[4]
            flags.append(flag)
            self.assertEqual(kwargs["timeout"], run_jol_audit.DEFAULT_TIMEOUT_S)
            stderr = "minor warning" if flag == "-XX:+UseCompressedOops" else ""
            return subprocess.CompletedProcess(cmd, 0, stdout=f"layout for {flag}\n", stderr=stderr)

        code, _ = self.run_main(fake_run)
        self.assertEqual(code, 0)
        self.assertEqual(flags, list(run_jol_audit.OOPS_FLAGS))
        report = self.output.read_text(encoding="utf-8")
        for fragment in (
            "# Zeta JOL Object Layout Audit",
            "## Mode: `-XX:+UseCompressedOops`",
            "layout for -XX:+UseCompressedOops",
            "### stderr (`+UseCompressedOops`)",
            "minor warning",
            "## Mode: `-XX:-UseCompressedOops`",
            "layout for -XX:-UseCompressedOops",
        ):
            self.assertIn(fragment, report)
        self.assertNotIn("### stderr (`-UseCompressedOops`)", report)
        self.assertEqual((self.root / "step-summary.md").read_text(encoding="utf-8"), report)

    def test_main_propagates_mode_failure_and_timeout(self) -> None:
        def failing(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
            if cmd[4] == "-XX:-UseCompressedOops":
                return subprocess.CompletedProcess(cmd, 2, stdout="", stderr="boom")
            return subprocess.CompletedProcess(cmd, 0, stdout="ok", stderr="")

        def timing_out(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            if cmd[4] == "-XX:-UseCompressedOops":
                raise subprocess.TimeoutExpired(cmd=cmd, timeout=float(kwargs["timeout"]))
            return subprocess.CompletedProcess(cmd, 0, stdout="ok", stderr="")

        for fake_run, extra, expected in (
            (failing, (), "-XX:-UseCompressedOops (exit 2)"),
            (timing_out, ("--timeout", "2"), "-XX:-UseCompressedOops (timed out after 2s)"),
        ):
            with self.subTest(expected=expected):
                code, err = self.run_main(fake_run, *extra)
                self.assertEqual(code, 1)
                self.assertFalse(self.output.exists())
                self.assertIn(expected, err)
        self.assertIn("boom", self.run_main(failing)[1])

    def test_read_java_version_timeout_and_failure(self) -> None:
        timeout = subprocess.TimeoutExpired(cmd=["java"], timeout=1.0)
        with mock.patch.object(run_jol_audit.subprocess, "run", side_effect=timeout):
            with self.assertRaises(RuntimeError) as ctx:
                run_jol_audit.read_java_version("java", timeout_s=1.0)
            self.assertIn("timed out", str(ctx.exception))
        failed = subprocess.CompletedProcess(["java"], 3, stdout="", stderr="boom")
        with mock.patch.object(run_jol_audit.subprocess, "run", return_value=failed):
            with self.assertRaises(RuntimeError) as ctx:
                run_jol_audit.read_java_version("java")
            self.assertIn("exit code 3", str(ctx.exception))

    def test_main_returns_1_when_jar_missing(self) -> None:
        err = io.StringIO()
        with redirect_stderr(err):
            code = run_jol_audit.main(["--jar", str(self.root / "missing.jar")])
        self.assertEqual(code, 1)
        self.assertIn("benchmark JAR not found", err.getvalue())

    def test_read_java_version_honors_patched_run_java(self) -> None:
        fake = mock.Mock(return_value=subprocess.CompletedProcess(["java", "-version"], 0, stdout="", stderr="jdk 21\n"))
        with mock.patch.object(run_jol_audit, "run_java", fake):
            self.assertEqual(run_jol_audit.read_java_version("java", timeout_s=5.0), "jdk 21")
        fake.assert_called_once_with("java", ["-version"], 5.0)


class RunAccuracyAuditTest(TempRootTest):
    def setUp(self) -> None:
        super().setUp()
        for name in ("system", "release", "version", "machine"):
            self.enterContext(mock.patch.object(run_accuracy_audit.platform, name, return_value="test"))
        self.enterContext(mock.patch.object(harness, "resolve_java", return_value="java"))
        self.jar = self.root / "benchmarks.jar"
        self.jar.write_bytes(b"jar")
        self.output = self.root / "nested" / "accuracy.md"

    def test_parse_args_and_build_command_include_seed_and_scenarios_without_jol_flag(self) -> None:
        parsed = run_accuracy_audit.parse_args(
            [
                "--jar",
                str(self.jar),
                "--output",
                str(self.output),
                "--seed",
                "42",
                "--scenarios",
                "zipf-0.8,cold-key-flood",
                "--timeout",
                "90",
            ]
        )
        self.assertEqual(parsed.jar, self.jar)
        self.assertEqual(parsed.output, self.output)
        self.assertEqual(parsed.seed, 42)
        self.assertEqual(parsed.scenarios, "zipf-0.8,cold-key-flood")
        self.assertEqual(parsed.timeout, 90.0)
        cmd = run_accuracy_audit.build_command(self.jar, seed=parsed.seed, scenarios=parsed.scenarios)
        self.assertEqual(
            cmd,
            [
                "-cp",
                str(self.jar),
                run_accuracy_audit.MAIN_CLASS,
                "--seed",
                "42",
                "--scenarios",
                "zipf-0.8,cold-key-flood",
            ],
        )
        self.assertFalse(any("jol.magicFieldOffset" in arg for arg in cmd))
        self.assertEqual(run_accuracy_audit.build_command(self.jar, seed=0), ["-cp", str(self.jar), run_accuracy_audit.MAIN_CLASS, "--seed", "0"])
        self.assertEqual(run_accuracy_audit.build_command(self.jar), ["-cp", str(self.jar), run_accuracy_audit.MAIN_CLASS])

    def test_main_writes_markdown_report_and_step_summary(self) -> None:
        seen_cmd: list[str] = []

        def fake_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            seen_cmd.extend(cmd)
            self.assertEqual(kwargs["timeout"], 120.0)
            return subprocess.CompletedProcess(cmd, 0, stdout="### Accuracy Results\n| `zipf-0.8` |", stderr="note")

        with (
            mock.patch.object(run_accuracy_audit, "read_java_version", return_value='openjdk version "21.0.2"'),
            mock.patch.object(run_accuracy_audit.subprocess, "run", side_effect=fake_run),
            mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(self.root / "step-summary.md")}),
            redirect_stdout(io.StringIO()),
        ):
            code = run_accuracy_audit.main(
                [
                    "--jar",
                    str(self.jar),
                    "--output",
                    str(self.output),
                    "--seed",
                    "7",
                    "--scenarios",
                    "zipf-0.8",
                    "--timeout",
                    "120",
                ]
            )
        self.assertEqual(code, 0)
        self.assertIn("--seed", seen_cmd)
        self.assertIn("7", seen_cmd)
        self.assertIn("zipf-0.8", seen_cmd)
        self.assertFalse(any("jol.magicFieldOffset" in arg for arg in seen_cmd))
        report = self.output.read_text(encoding="utf-8")
        for fragment in (
            "# Zeta Detection Accuracy Audit",
            "### Accuracy Results",
            "| `zipf-0.8` |",
            "### stderr",
            "note",
        ):
            self.assertIn(fragment, report)
        self.assertEqual((self.root / "step-summary.md").read_text(encoding="utf-8"), report)

    def test_main_omits_stderr_section_and_writes_stdout_when_no_output(self) -> None:
        out = io.StringIO()
        proc = subprocess.CompletedProcess(["java"], 0, stdout="### Clean Results\n", stderr="")
        with (
            mock.patch.object(run_accuracy_audit, "read_java_version", return_value='openjdk version "21.0.2"'),
            mock.patch.object(run_accuracy_audit.subprocess, "run", return_value=proc),
            mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": ""}),
            redirect_stdout(out),
        ):
            code = run_accuracy_audit.main(["--jar", str(self.jar)])
        self.assertEqual(code, 0)
        self.assertIn("### Clean Results", out.getvalue())
        self.assertNotIn("### stderr", out.getvalue())

    def test_read_java_version_honors_patched_run_java(self) -> None:
        fake = mock.Mock(return_value=subprocess.CompletedProcess(["java", "-version"], 0, stdout="", stderr="jdk 21\n"))
        with mock.patch.object(run_accuracy_audit, "run_java", fake):
            self.assertEqual(run_accuracy_audit.read_java_version("java", timeout_s=5.0), "jdk 21")
        fake.assert_called_once_with("java", ["-version"], 5.0)

    def test_main_returns_1_on_missing_jar_failure_timeout_and_java_error(self) -> None:
        err = io.StringIO()
        with redirect_stderr(err):
            self.assertEqual(run_accuracy_audit.main(["--jar", str(self.root / "missing.jar")]), 1)
        self.assertIn("benchmark JAR not found", err.getvalue())

        failing = subprocess.CompletedProcess(["java"], 3, stdout="partial", stderr="accuracy boom")
        timeout = subprocess.TimeoutExpired(cmd=["java"], timeout=5.0)
        for effect, extra, expected in (
            (failing, (), ("exit 3", "accuracy boom", "partial")),
            (timeout, ("--timeout", "5"), ("timed out after 5s",)),
        ):
            with self.subTest(expected=expected):
                err = io.StringIO()
                with (
                    mock.patch.object(run_accuracy_audit, "read_java_version", return_value='openjdk version "21"'),
                    mock.patch.object(run_accuracy_audit.subprocess, "run", side_effect=[effect]),
                    redirect_stderr(err),
                ):
                    code = run_accuracy_audit.main(["--jar", str(self.jar), "--output", str(self.output), *extra])
                self.assertEqual(code, 1)
                self.assertFalse(self.output.exists())
                for fragment in expected:
                    self.assertIn(fragment, err.getvalue())

        err = io.StringIO()
        with (
            mock.patch.object(harness, "resolve_java", side_effect=FileNotFoundError("no java")),
            redirect_stderr(err),
        ):
            self.assertEqual(run_accuracy_audit.main(["--jar", str(self.jar)]), 1)
        self.assertIn("no java", err.getvalue())


class VerifyHelmTest(TempRootTest):
    def _synthetic_rendered(self, scenario: verify_helm.Scenario) -> str:
        app_yml = "zeta:\n  worker:\n"
        if scenario.name == "single-tenant-default":
            app_yml += "    defaults:\n      hot-qps: 1000\n    rules:\n      - id: hot-orders\n"
        elif scenario.name == "single-tenant-rules-list":
            app_yml += "    rules:\n      - id: hot-orders\n"
        elif scenario.name == "multi-tenant":
            app_yml += (
                "    tenants:\n"
                "      order-service:\n"
                "        allowed-client-identities:\n          - id1\n"
                "        defaults:\n          hot-qps: 1\n"
                "        rules:\n          - id: r1\n"
                "      payment-service:\n"
                "        allowed-client-identities:\n          - id2\n"
            )
        else:
            app_yml = "{}"
        indented_app = "\n".join(f"    {line}" for line in app_yml.splitlines())
        body = "\n".join(
            [
                "apiVersion: v1",
                "kind: ConfigMap",
                "metadata:",
                "  name: zeta-worker-config",
                "data:",
                "  application.yml: |",
                indented_app,
                "---",
                "apiVersion: apps/v1",
                "kind: StatefulSet",
                *scenario.required_fragments,
            ]
        )
        return body + "\n"

    def test_build_commands_include_strict_flags_and_crd_schema(self) -> None:
        chart_dir = self.root / verify_helm.CHART_REL
        values_file = self.root / "values.yaml"
        raw_manifest = self.root / verify_helm.RAW_MANIFEST_REL
        self.assertEqual(verify_helm.build_lint_cmd("helm", chart_dir), ["helm", "lint", "--strict", str(chart_dir)])
        self.assertEqual(
            verify_helm.build_template_cmd("helm", chart_dir, values_file),
            ["helm", "template", "zeta-worker", str(chart_dir), "-f", str(values_file)],
        )
        self.assertEqual(
            verify_helm.build_kubeconform_cmd("kubeconform", "1.31.0", manifest_file=raw_manifest),
            ["kubeconform", "-strict", "-summary", "-kubernetes-version", "1.31.0", str(raw_manifest)],
        )
        self.assertEqual(
            verify_helm.build_kubeconform_cmd("kubeconform", "1.31.0", with_crd_schemas=True),
            [
                "kubeconform",
                "-strict",
                "-summary",
                "-kubernetes-version",
                "1.31.0",
                "-schema-location",
                "default",
                "-schema-location",
                verify_helm.CRD_SCHEMA_LOCATION,
            ],
        )
        self.assertEqual(
            verify_helm.build_kubeconform_cmd(
                "kubeconform",
                "1.31.0",
                with_crd_schemas=True,
                crd_schema_location="/tmp/schemas",
            ),
            [
                "kubeconform",
                "-strict",
                "-summary",
                "-kubernetes-version",
                "1.31.0",
                "-schema-location",
                "default",
                "-schema-location",
                "/tmp/schemas",
            ],
        )

    def test_resolve_tool_prefers_explicit_and_errors_when_missing(self) -> None:
        self.assertEqual(verify_helm.resolve_tool("helm", "/custom/helm"), "/custom/helm")
        with mock.patch.object(verify_helm.shutil, "which", return_value="/usr/bin/helm"):
            self.assertEqual(verify_helm.resolve_tool("helm", None), "/usr/bin/helm")
        with mock.patch.object(verify_helm.shutil, "which", return_value=None):
            with self.assertRaises(FileNotFoundError):
                verify_helm.resolve_tool("kubeconform", None)

    def test_scenarios_cover_expected_cases(self) -> None:
        names = {scenario.name for scenario in verify_helm.SCENARIOS}
        self.assertEqual(
            names,
            {
                "single-tenant-default",
                "single-tenant-rules-list",
                "multi-tenant",
                "tls-pem-mtls",
                "tls-ssl-bundle",
                "servicemonitor-and-networkpolicy",
            },
        )
        for scenario in verify_helm.SCENARIOS:
            with self.subTest(scenario=scenario.name):
                self.assertEqual(verify_helm.validate_yaml_structure(scenario.values_yaml), [])

    def test_extract_configmap_application_yml(self) -> None:
        rendered = """apiVersion: v1
kind: Service
metadata:
  name: zeta-worker
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: zeta-worker-config
data:
  application.yml: |
    zeta:
      worker:
        rules:
          - id: users
            match: "users:*"
---
apiVersion: apps/v1
kind: StatefulSet
"""
        self.assertEqual(
            verify_helm.extract_configmap_application_yml(rendered),
            'zeta:\n  worker:\n    rules:\n      - id: users\n        match: "users:*"',
        )
        self.assertIsNone(verify_helm.extract_configmap_application_yml("kind: Service\n"))

    def test_validate_yaml_structure_accepts_valid_and_rejects_broken_yaml(self) -> None:
        valid_docs = (
            "{}",
            "",
            'zeta:\n  worker:\n    defaults:\n      hot-qps: 1000\n    rules:\n    - id: a\n      match: "x:*"\n',
            "zeta:\n  worker:\n    tenants:\n      svc:\n        allowed-client-identities:\n        - id-1\n        auth-tokens:\n        - tok-1\n        defaults:\n          hot-qps: 1\n        rules:\n        - id: r1\n          match: a:*\n      svc2:\n        auth-tokens:\n        - tok-2\n",
            "zeta:\n  worker:\n    rules:\n      - id: a\n        note: |\n          free text: [not yaml\n",
            "appName: order-service # inline comment\nlist:\n  - 'a: b' # trailing\n  - \"c#d\"\n",
        )
        invalid_docs = (
            ("zeta:\n\tworker: {}\n", "tab character"),
            ("zeta:\n  worker:\n    a: 1\n    - bad\n", "sequence item misaligned"),
            ("zeta:\n  worker: 1\n    child: 2\n", "unexpected indent"),
            ("zeta:\n  worker:\n    a: 1\n   b: 2\n", "does not match any outer block"),
            ("zeta:\n  match: \"unclosed\n", "unclosed quote"),
            ("zeta:\n  items: [1, 2\n", "unclosed delimiter"),
            ("zeta:\n  just-a-scalar\n", "invalid mapping entry"),
            ("- item\n", "root must be a mapping"),
        )
        with mock.patch.object(verify_helm, "_yaml", None):
            for doc in valid_docs:
                with self.subTest(valid=doc):
                    self.assertEqual(verify_helm.validate_yaml_structure(doc), [])
            for doc, expected in invalid_docs:
                with self.subTest(invalid=expected):
                    errs = verify_helm.validate_yaml_structure(doc)
                    self.assertTrue(errs, f"Expected error containing {expected!r} for {doc!r}")
                    self.assertIn(expected, "\n".join(errs))

    def test_check_rendered_scenario_flags_leaks_fragments_and_bad_configmap(self) -> None:
        scenario = verify_helm.SCENARIOS[4]  # tls-ssl-bundle
        good = self._synthetic_rendered(scenario)
        self.assertEqual(verify_helm.check_rendered_scenario(scenario, good), [])

        bad = good + "\n<no value>\n/etc/zeta/tls\n"
        errors = verify_helm.check_rendered_scenario(scenario, bad)
        joined = "\n".join(errors)
        self.assertIn("<no value>", joined)
        self.assertIn("forbidden fragment: '/etc/zeta/tls'", joined)

        missing_cm = "kind: StatefulSet\nZETA_TRANSPORT_TLS_ENABLED\nZETA_TRANSPORT_TLS_BUNDLE\nzeta-grpc\n"
        self.assertTrue(
            any("ConfigMap data.application.yml" in err for err in verify_helm.check_rendered_scenario(scenario, missing_cm))
        )

    def test_verify_runs_lint_raw_and_all_scenarios_with_mocked_runner(self) -> None:
        calls: list[tuple[list[str], str | None]] = []
        seen_values_files: list[pathlib.Path] = []
        by_name = {scenario.name: scenario for scenario in verify_helm.SCENARIOS}

        def fake_runner(cmd: list[str], *, stdin_text: str | None = None) -> subprocess.CompletedProcess[str]:
            calls.append((cmd, stdin_text))
            if cmd[:2] == ["helm", "lint"]:
                return subprocess.CompletedProcess(cmd, 0, stdout="1 chart(s) linted\n", stderr="")
            if cmd[:2] == ["helm", "template"]:
                values_path = pathlib.Path(cmd[-1])
                seen_values_files.append(values_path)
                self.assertTrue(values_path.is_file())
                scenario = by_name[values_path.stem]
                return subprocess.CompletedProcess(cmd, 0, stdout=self._synthetic_rendered(scenario), stderr="")
            return subprocess.CompletedProcess(cmd, 0, stdout="Summary: 5 resources found\n", stderr="")

        with redirect_stdout(io.StringIO()):
            errors = verify_helm.verify(self.root, helm="helm", kubeconform="kubeconform", runner=fake_runner)

        self.assertEqual(errors, [])
        self.assertEqual(len(calls), 2 + 2 * len(verify_helm.SCENARIOS))
        self.assertEqual(calls[0][0][:3], ["helm", "lint", "--strict"])
        self.assertEqual(calls[1][0][-1], str(self.root / verify_helm.RAW_MANIFEST_REL))
        self.assertTrue(all(not path.exists() for path in seen_values_files), "temp values files must be cleaned up")

        def failing_lint(cmd: list[str], *, stdin_text: str | None = None) -> subprocess.CompletedProcess[str]:
            if cmd[:2] == ["helm", "lint"]:
                return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="lint failed")
            if cmd[:2] == ["helm", "template"]:
                return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="bad template")
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="schema error")

        errors = verify_helm.verify(self.root, helm="helm", kubeconform="kubeconform", runner=failing_lint)
        self.assertEqual(len(errors), 2 + len(verify_helm.SCENARIOS))
        self.assertIn("lint failed", errors[0])
        self.assertIn("schema error", errors[1])

    def test_main_returns_exit_code_for_missing_tool_and_verify_result(self) -> None:
        err = io.StringIO()
        with mock.patch.object(verify_helm, "resolve_tool", side_effect=FileNotFoundError("no helm")), redirect_stderr(err):
            self.assertEqual(verify_helm.main([]), 1)
        self.assertIn("no helm", err.getvalue())

        out = io.StringIO()
        with (
            mock.patch.object(verify_helm, "resolve_tool", side_effect=lambda name, _exp: name),
            mock.patch.object(verify_helm, "verify", return_value=[]),
            redirect_stdout(out),
        ):
            self.assertEqual(verify_helm.main([]), 0)
        self.assertIn("PASS: validated Helm chart", out.getvalue())

        err = io.StringIO()
        with (
            mock.patch.object(verify_helm, "resolve_tool", side_effect=lambda name, _exp: name),
            mock.patch.object(verify_helm, "verify", return_value=["boom"]),
            redirect_stderr(err),
        ):
            self.assertEqual(verify_helm.main([]), 1)
        self.assertIn("FAIL: boom", err.getvalue())


if __name__ == "__main__":
    unittest.main()
