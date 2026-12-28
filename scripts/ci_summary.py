#!/usr/bin/env python3
"""Render a Markdown summary of Surefire/Failsafe XML and JaCoCo XML reports for every reactor module."""

from __future__ import annotations

import argparse
import pathlib
import sys
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, fields
from xml.etree import ElementTree

import harness

AGGREGATE_MIN_LINE = 0.87
AGGREGATE_MIN_BRANCH = 0.76
AGGREGATE_LABEL = "Aggregate (incl. ITs)"
AGGREGATE_REPORT = "testing/coverage-report/target/site/jacoco-aggregate/jacoco.xml"
JACOCO_REPORTS = ("target/site/jacoco/jacoco.xml",)
JACOCO_COUNTERS = {"LINE": "line", "BRANCH": "branch"}
TEST_COUNTS = ("tests", "failures", "errors", "skipped")
TEST_REPORTS = ("target/surefire-reports/TEST-*.xml", "target/failsafe-reports/TEST-*.xml")


@dataclass
class ModuleSummary:
    tests: int = 0
    errors: int = 0
    skipped: int = 0
    failures: int = 0
    line_missed: int = 0
    line_covered: int = 0
    branch_missed: int = 0
    branch_covered: int = 0

    def add(self, other: ModuleSummary) -> None:
        for field in fields(self):
            setattr(self, field.name, getattr(self, field.name) + getattr(other, field.name))

    @property
    def line(self) -> float | None:
        return ratio(self.line_covered, self.line_missed)

    @property
    def branch(self) -> float | None:
        return ratio(self.branch_covered, self.branch_missed)


def ratio(covered: int, missed: int) -> float | None:
    total = covered + missed
    return covered / total if total else None


def parse_int(value: str | None) -> int:
    try:
        return int(value or 0)
    except ValueError:
        return 0


def read_report(path: pathlib.Path, kind: str) -> ElementTree.Element | None:
    try:
        return ElementTree.parse(path).getroot()
    except (ElementTree.ParseError, OSError) as exc:
        print(f"WARN: skipping unreadable {kind} {path}: {exc}", file=sys.stderr)
        return None


def module_reports(
    root: pathlib.Path,
    modules: Iterable[str],
    patterns: Iterable[str],
    kind: str,
) -> Iterator[tuple[str, ElementTree.Element]]:
    for module in modules:
        for pattern in patterns:
            for path in sorted((root / module).glob(pattern)):
                report = read_report(path, kind)
                if report is not None:
                    yield module, report


def jacoco_summary(report: ElementTree.Element) -> ModuleSummary:
    """Read the report-level LINE and BRANCH counters; nested package/class counters are ignored."""
    counters: dict[str, int] = {}
    for counter in report.findall("counter"):
        kind = JACOCO_COUNTERS.get(counter.get("type", ""))
        if kind:
            counters[f"{kind}_missed"] = parse_int(counter.get("missed"))
            counters[f"{kind}_covered"] = parse_int(counter.get("covered"))
    return ModuleSummary(**counters)


def collect_modules(root: pathlib.Path) -> dict[str, ModuleSummary]:
    modules: dict[str, ModuleSummary] = {}
    reactor = harness.reactor_modules(root)
    for module, suite in module_reports(root, reactor, TEST_REPORTS, "test report"):
        suite_counts = {name: parse_int(suite.get(name)) for name in TEST_COUNTS}
        modules.setdefault(module, ModuleSummary()).add(ModuleSummary(**suite_counts))
    for module, report in module_reports(root, reactor, JACOCO_REPORTS, "JaCoCo report"):
        modules.setdefault(module, ModuleSummary()).add(jacoco_summary(report))
    return modules


def collect_aggregate(root: pathlib.Path) -> ModuleSummary | None:
    """Return the aggregate JaCoCo counters, or None when the report is missing, unreadable or empty."""
    path = root / AGGREGATE_REPORT
    if not path.is_file():
        return None
    report = read_report(path, "aggregate JaCoCo report")
    if report is None:
        return None
    summary = jacoco_summary(report)
    return None if summary.line is None and summary.branch is None else summary


def percent(value: float | None) -> str:
    return "N/A" if value is None else f"{value * 100:.1f}%"


def bold(*cells: str) -> list[str]:
    return [f"**{cell}**" for cell in cells]


def row(*cells: str) -> str:
    return "| " + " | ".join(cells) + " |"


def counts(item: ModuleSummary) -> list[str]:
    return [str(getattr(item, name)) for name in TEST_COUNTS]


def coverage(item: ModuleSummary) -> list[str]:
    return [percent(item.line), percent(item.branch)]


def render_markdown(modules: dict[str, ModuleSummary], aggregate: ModuleSummary | None = None) -> str:
    rows = [row(f"`{name}`", *counts(item), *coverage(item)) for name, item in sorted(modules.items())]
    if not rows:
        rows.append(row("_none_", "0", "0", "0", "0", "N/A", "N/A"))
    if aggregate is not None:
        rows.append(row(*bold(AGGREGATE_LABEL), "—", "—", "—", "—", *bold(*coverage(aggregate))))
    if modules:
        total = ModuleSummary()
        for item in modules.values():
            total.add(item)
        rows.append(row(*bold("Total", *counts(total), *coverage(total))))
    header = [
        "### Test & Coverage Summary",
        "",
        "| Module | Tests | Failures | Errors | Skipped | Line % | Branch % |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    return "\n".join(header + rows) + "\n"


def check_aggregate_floor(aggregate: ModuleSummary) -> list[str]:
    floors = (("LINE", aggregate.line, AGGREGATE_MIN_LINE), ("BRANCH", aggregate.branch, AGGREGATE_MIN_BRANCH))
    violations: list[str] = []
    for kind, value, floor in floors:
        if value is None:
            violations.append(f"Aggregate {kind} coverage counter is missing or empty")
        elif value < floor:
            violations.append(f"Aggregate {kind} coverage {value * 100:.2f}% is below floor {floor * 100:.0f}%")
    return violations


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Render a Markdown summary of test and coverage reports.")
    parser.add_argument(
        "--enforce-aggregate",
        action="store_true",
        help=(
            f"Fail when {AGGREGATE_REPORT} is missing or below "
            f"{AGGREGATE_MIN_LINE * 100:.0f}%% line / {AGGREGATE_MIN_BRANCH * 100:.0f}%% branch."
        ),
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    aggregate = collect_aggregate(harness.ROOT)
    markdown = render_markdown(collect_modules(harness.ROOT), aggregate)
    print(markdown, end="")
    harness.append_step_summary(markdown)
    if not args.enforce_aggregate:
        return 0
    if aggregate is None:
        print(f"FAIL: aggregate JaCoCo report {AGGREGATE_REPORT} is missing, unreadable or empty", file=sys.stderr)
        return 1
    violations = check_aggregate_floor(aggregate)
    for violation in violations:
        print(f"FAIL: {violation}", file=sys.stderr)
    if violations:
        return 1
    print(
        f"PASS: aggregate coverage meets floors (line >= {AGGREGATE_MIN_LINE * 100:.0f}%, "
        f"branch >= {AGGREGATE_MIN_BRANCH * 100:.0f}%)."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
