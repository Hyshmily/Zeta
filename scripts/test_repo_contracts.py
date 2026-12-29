#!/usr/bin/env python3
"""Static repository-contract tests that require no JVM (stdlib only)."""

from __future__ import annotations

import fnmatch
import functools
import json
import pathlib
import re
import subprocess
import unittest
from xml.etree import ElementTree

import harness
import verify_release
import worker_smoke

REPO_ROOT = harness.ROOT
WORKFLOW_DIR = REPO_ROOT / ".github" / "workflows"
WIRE_FRAME = "common/src/main/java/io/github/hyshmily/zeta/transport/wire/WireFrame.java"
WIRE_GOLDEN_DIR = REPO_ROOT / "common/src/test/resources/wire-golden"
TEST_HYGIENE = "testing/integration-tests/src/test/java/io/github/hyshmily/zeta/it/TestHygieneTest.java"
METADATA = "src/main/resources/META-INF/additional-spring-configuration-metadata.json"
METADATA_MODULES = ("common", "transport-grpc", "worker")
JUNIT_PROP_MODULES = ("common", "transport-grpc", "worker", "testing/integration-tests")
SUREFIRE_FAILSAFE = frozenset({"maven-surefire-plugin", "maven-failsafe-plugin"})
INTERNAL_PROFILES = frozenset({"artifacts", "common-test-jar", "github-packages", "release", "skip-delombok-without-sources"})
PROFILE_ARG_RE = re.compile(r"(?<![\w-])-P\s*([A-Za-z0-9_,.-]+)")
SCRIPT_REF_RE = re.compile(r"scripts/[\w.-]+\.py")
TAG_CONST_RE = re.compile(r"public\s+static\s+final\s+byte\s+(TAG_\w+)\s*=\s*(\d+)\s*;")
TAG_ENUM_RE = re.compile(r"\b[A-Z_]+\s*\(\s*(TAG_\w+)\s*\)")
RUN_RE = re.compile(r"^(\s*)(?:-\s+)?run:\s*(.*)$")
BLOCK_SCALARS = frozenset({"|", "|-", "|+", ">", ">-", ">+"})
MD_LINK_RE = re.compile(r"(?<!\!)\[[^\]]*\]\(([^)]+)\)")
MD_HEADING_RE = re.compile(r"^(#{1,6})\s+(.*?)\s*#*\s*$")
MD_CODE_FENCE_RE = re.compile(r"^\s*(```+|~~~+)")
MD_SEP_CELL_RE = re.compile(r"^:?-{2,}:?$")
PROP_BACKTICK_RE = re.compile(r"`(zeta\.[a-z0-9]+(?:[.-][a-z0-9]+)*)(?:\[\])?`")
INLINE_CODE_RE = re.compile(r"`[^`]*`")
METER_NAME_RE = re.compile(
    r'(?:METRIC_\w+\s*=\s*|(?:Gauge|FunctionCounter|Counter|Timer)\.builder\(\s*|(?:gauge|gaugeDouble|counter)\(\s*registry,\s*)"(zeta\.[a-z0-9.]+)"'
)
METER_SOURCES = (
    "common/src/main/java/io/github/hyshmily/zeta/autoconfigure/ZetaMicrometerAutoConfiguration.java",
    "worker/src/main/java/io/github/hyshmily/zeta/worker/metrics/WorkerDetectionMetrics.java",
    "worker/src/main/java/io/github/hyshmily/zeta/worker/config/WorkerAutoConfiguration.java",
)
METER_SCAN_DIRS = (
    "common/src/main/java",
    "worker/src/main/java",
)
HELM_CHART_DIR = REPO_ROOT / "deploy/helm/zeta-worker"
OBSERVABILITY_ALERTS = "deploy/observability/prometheus-alerts.yaml"
OBSERVABILITY_DASHBOARD = "deploy/observability/grafana-dashboard.json"
PSS_REQUIRED_FRAGMENTS = (
    "runAsNonRoot",
    "readOnlyRootFilesystem",
    "allowPrivilegeEscalation: false",
    "RuntimeDefault",
    "ALL",
)
METER_CONST_RE = re.compile(r'public\s+static\s+final\s+String\s+(METRIC_\w+)\s*=\s*"(zeta\.[a-z0-9.]+)"\s*;')
METER_BUILDER_RE = re.compile(
    r'\b(Gauge|FunctionCounter|Counter|Timer)\.builder\(\s*(?:"(zeta\.[a-z0-9.]+)"|(METRIC_\w+)\b)([\s\S]{0,400}?)\.register\('
)
METER_HELPER_RE = re.compile(
    r'\b(gauge|gaugeDouble|counter)\(\s*registry\s*,\s*(?:"(zeta\.[a-z0-9.]+)"|(METRIC_\w+))\s*,\s*"[^"]*"\s*,\s*"([^"]+)"'
)
REGISTER_COUNTER_RE = re.compile(
    r'\bregisterCounter\(\s*(?:\w+\s*,\s*){1,2}(?:"(zeta\.[a-z0-9.]+)"|(METRIC_\w+))\s*,[^;]*?,\s*"([^"]+)"\s*,\s*"[^"]*"\s*\)'
)
RULE_COUNTER_RE = re.compile(
    r'\b(?:rule|shadow)Counter\(\s*(?:"(zeta\.[a-z0-9.]+)"|(METRIC_\w+))\s*,\s*[^,]+,\s*[^,]+,\s*"([^"]+)"'
)
BASE_UNIT_RE = re.compile(r'\.baseUnit\(\s*"([^"]+)"\s*\)')
PROM_METRIC_RE = re.compile(r"\bzeta_[a-z0-9_]+\b")
QUOTED_STR_RE = re.compile(r'"(?:\\.|[^"\\])*"')
EXPR_RE = re.compile(r"^(\s*)(?:-\s+)?expr:\s*(.*)$")
DOC_PAIR_FILES = (
    ("README.md", "README.zh.md"),
    ("docs/API.md", "docs/API.zh.md"),
    ("docs/EXTENSIONS.md", "docs/EXTENSIONS.zh.md"),
    ("docs/CONFIG.md", "docs/CONFIG.zh.md"),
    ("docs/MONITOR.md", "docs/MONITOR.zh.md"),
    ("docs/DEPLOY.md", "docs/DEPLOY.zh.md"),
    ("examples/standalone/README.md", "examples/standalone/README.zh.md"),
    ("examples/cluster-compose/README.md", "examples/cluster-compose/README.zh.md"),
    ("examples/worker-nacos/README.md", "examples/worker-nacos/README.zh.md"),
)


@functools.cache
def read(rel: str) -> str:
    return (REPO_ROOT / rel).read_text(encoding="utf-8")


@functools.cache
def root_pom() -> ElementTree.Element:
    return ElementTree.parse(REPO_ROOT / "pom.xml").getroot()


def parse_wire_frame_tags() -> set[int]:
    source = read(WIRE_FRAME)
    constants = {name: int(value) for name, value in TAG_CONST_RE.findall(source)}
    enum_refs = TAG_ENUM_RE.findall(source)
    if not enum_refs:
        raise AssertionError("No WireFrame.Tag enum entries parsed from WireFrame.java")
    return {constants[ref] for ref in enum_refs}


def parse_hex_bytes(text: str, name: str) -> bytes:
    joined = "".join(ch for line in text.splitlines() for ch in line.split("#", 1)[0] if not ch.isspace())
    if not joined:
        raise AssertionError(f"{name}: empty hex payload")
    if len(joined) % 2 != 0:
        raise AssertionError(f"{name}: odd hex digit count ({len(joined)})")
    try:
        return bytes.fromhex(joined)
    except ValueError as exc:
        raise AssertionError(f"{name}: non-hex character present") from exc


def pom_profiles() -> set[str]:
    """Profile ids declared by the root POM and every reactor module POM."""
    poms = [
        root_pom(),
        *(ElementTree.parse(REPO_ROOT / module / "pom.xml").getroot() for module in harness.reactor_modules()),
    ]
    return {profile for pom in poms for profile in harness.find_texts(pom, "profiles/profile/id")}


def profile_plugin_artifacts(profile_id: str) -> list[str]:
    return [
        artifact_id
        for profile in harness.find_all(root_pom(), "profiles/profile")
        if harness.find_text(profile, "id") == profile_id
        for artifact_id in harness.find_texts(profile, ".//plugin/artifactId")
    ]


def profile_args(text: str) -> set[str]:
    return {profile for match in PROFILE_ARG_RE.findall(text) for profile in match.split(",") if profile}


def parse_kv(text: str) -> dict[str, str]:
    pairs: dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            pairs[key.strip()] = value.strip()
    return pairs


def parse_workflow_jobs(text: str) -> dict[str, str]:
    jobs: dict[str, list[str]] = {}
    in_jobs = False
    current: str | None = None
    for line in text.splitlines():
        if re.match(r"^jobs:\s*$", line):
            in_jobs = True
            continue
        if not in_jobs:
            continue
        if line and not line[0].isspace() and not line.startswith("#"):
            break
        match = re.match(r"^  ([A-Za-z0-9_-]+):\s*$", line)
        if match:
            current = match.group(1)
            jobs[current] = []
        elif current is not None:
            jobs[current].append(line)
    return {name: "\n".join(body) for name, body in jobs.items()}


def extract_run_blocks(text: str) -> list[str]:
    """Extract inline and block-scalar `run:` payloads from a workflow file."""
    lines = text.splitlines()
    blocks: list[str] = []
    index = 0
    while index < len(lines):
        match = RUN_RE.match(lines[index])
        index += 1
        if not match:
            continue
        value = match.group(2).strip()
        if value not in BLOCK_SCALARS:
            blocks.append(value)
            continue
        indent = len(match.group(1))
        body: list[str] = []
        while index < len(lines):
            line = lines[index]
            if line.strip() and len(line) - len(line.lstrip(" ")) <= indent:
                break
            body.append(line if line.strip() else "")
            index += 1
        blocks.append("\n".join(body))
    return blocks


def strip_fenced_code(text: str) -> list[str]:
    """Return non-fenced lines from Markdown while preserving line numbers via blank placeholders."""
    out: list[str] = []
    fence: str | None = None
    for line in text.splitlines():
        match = MD_CODE_FENCE_RE.match(line)
        if match:
            marker = match.group(1)
            if fence is None:
                fence = marker[0] * len(marker)
            elif marker[0] == fence[0] and len(marker) >= len(fence):
                fence = None
            out.append("")
            continue
        out.append("" if fence is not None else line)
    return out


def github_slug(heading: str) -> str:
    """Approximate GitHub Markdown heading slugification for ASCII and CJK headings."""
    cleaned = re.sub(r"`([^`]*)`", r"\1", heading)
    cleaned = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", cleaned)
    cleaned = cleaned.strip().lower()
    chars: list[str] = []
    for ch in cleaned:
        if ch.isalnum() or ch in (" ", "-", "_") or "\u4e00" <= ch <= "\u9fff":
            chars.append(ch)
    return "".join(chars).replace(" ", "-")


def markdown_anchors(path: pathlib.Path) -> set[str]:
    anchors: set[str] = set()
    seen: dict[str, int] = {}
    for line in strip_fenced_code(path.read_text(encoding="utf-8")):
        match = MD_HEADING_RE.match(line)
        if not match:
            continue
        base = github_slug(match.group(2))
        count = seen.get(base, 0)
        seen[base] = count + 1
        anchors.add(base if count == 0 else f"{base}-{count}")
    return anchors


def split_md_row(line: str) -> list[str]:
    """Split a Markdown table row on unescaped pipes."""
    stripped = line.strip()
    if stripped.startswith("|"):
        stripped = stripped[1:]
    if stripped.endswith("|") and not stripped.endswith("\\|"):
        stripped = stripped[:-1]
    cells: list[str] = []
    buf: list[str] = []
    escaped = False
    for ch in stripped:
        if escaped:
            buf.append(ch)
            escaped = False
        elif ch == "\\":
            escaped = True
            buf.append(ch)
        elif ch == "|":
            cells.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
    cells.append("".join(buf).strip())
    return cells


def parse_md_tables(text: str) -> list[tuple[int, list[list[str]]]]:
    """Return ``(start_line_1based, rows)`` for each GFM table outside fenced code blocks."""
    lines = strip_fenced_code(text)
    tables: list[tuple[int, list[list[str]]]] = []
    idx = 0
    while idx + 1 < len(lines):
        header = lines[idx]
        sep = lines[idx + 1]
        if "|" in header and "|" in sep:
            sep_cells = split_md_row(sep)
            if len(sep_cells) >= 2 and all(MD_SEP_CELL_RE.match(c.replace(" ", "")) for c in sep_cells):
                rows = [split_md_row(header), sep_cells]
                end = idx + 2
                while end < len(lines) and lines[end].strip().startswith("|"):
                    rows.append(split_md_row(lines[end]))
                    end += 1
                tables.append((idx + 1, rows))
                idx = end
                continue
        idx += 1
    return tables


def markdown_files() -> list[pathlib.Path]:
    files = sorted(REPO_ROOT.glob("*.md"))
    files.extend(sorted((REPO_ROOT / ".github").glob("*.md")))
    files.extend(sorted((REPO_ROOT / "docs").rglob("*.md")))
    files.extend(sorted((REPO_ROOT / "examples").rglob("*.md")))
    return files


def heading_signature(text: str) -> list[int]:
    levels: list[int] = []
    for line in strip_fenced_code(text):
        match = MD_HEADING_RE.match(line)
        if match:
            levels.append(len(match.group(1)))
    return levels


def table_backtick_first_col(text: str) -> set[str]:
    names: set[str] = set()
    for _, rows in parse_md_tables(text):
        for row in rows[2:]:
            names.update(PROP_BACKTICK_RE.findall(row[0]))
    return names


@functools.cache
def workflows() -> tuple[tuple[str, str], ...]:
    return tuple((path.name, path.read_text(encoding="utf-8")) for path in sorted(WORKFLOW_DIR.glob("*.yml")))


def prometheus_metric_names(name: str, meter_type: str, base_unit: str | None) -> set[str]:
    """Derive Prometheus exposition names matching Micrometer 1.15 PrometheusNamingConvention."""
    base = name.replace(".", "_")
    if meter_type == "Timer":
        if not base.endswith("_seconds"):
            base += "_seconds"
        return {f"{base}_bucket", f"{base}_sum", f"{base}_count", f"{base}_max"}
    if base_unit and not base.endswith(f"_{base_unit}"):
        base += f"_{base_unit}"
    if meter_type in ("Counter", "FunctionCounter"):
        return {f"{base}_total"}
    return {base}


def _load_meter_sources() -> tuple[list[str], dict[str, str]]:
    sources: list[str] = []
    constants: dict[str, str] = {}
    for rel_dir in METER_SCAN_DIRS:
        for java_file in sorted((REPO_ROOT / rel_dir).rglob("*.java")):
            text = java_file.read_text(encoding="utf-8")
            sources.append(text)
            for defined_const, metric_name in METER_CONST_RE.findall(text):
                constants[defined_const] = metric_name
    return sources, constants


def _resolve_metric_name(raw_literal: str, symbol: str, constants: dict[str, str]) -> str | None:
    return raw_literal if raw_literal else constants.get(symbol)


def _extract_source_metrics(text: str, constants: dict[str, str]) -> set[str]:
    metrics: set[str] = set()
    for meter_type, literal, const_name, body in METER_BUILDER_RE.findall(text):
        name = _resolve_metric_name(literal, const_name, constants)
        if name:
            unit_match = BASE_UNIT_RE.search(body)
            unit = unit_match.group(1) if unit_match else None
            metrics.update(prometheus_metric_names(name, meter_type, unit))
    for helper, literal, const_name, unit in METER_HELPER_RE.findall(text):
        name = _resolve_metric_name(literal, const_name, constants)
        if name:
            meter_type = "FunctionCounter" if helper == "counter" else "Gauge"
            metrics.update(prometheus_metric_names(name, meter_type, unit))
    for pattern in (REGISTER_COUNTER_RE, RULE_COUNTER_RE):
        for literal, const_name, unit in pattern.findall(text):
            name = _resolve_metric_name(literal, const_name, constants)
            if name:
                metrics.update(prometheus_metric_names(name, "FunctionCounter", unit))
    return metrics


def registered_prometheus_metrics() -> set[str]:
    """Scan main Java sources in common/ and worker/ for registered Micrometer meters."""
    sources, constants = _load_meter_sources()
    metrics: set[str] = set()
    for text in sources:
        metrics.update(_extract_source_metrics(text, constants))
    return metrics


def extract_alert_exprs(text: str) -> list[str]:
    """Extract inline and block-scalar `expr:` payloads from a PrometheusRule YAML file."""
    lines = text.splitlines()
    exprs: list[str] = []
    index = 0
    while index < len(lines):
        match = EXPR_RE.match(lines[index])
        index += 1
        if not match:
            continue
        value = match.group(2).strip()
        if value not in BLOCK_SCALARS:
            exprs.append(value)
            continue
        indent = len(match.group(1))
        body: list[str] = []
        while index < len(lines):
            line = lines[index]
            if line.strip() and len(line) - len(line.lstrip(" ")) <= indent:
                break
            body.append(line if line.strip() else "")
            index += 1
        exprs.append("\n".join(body))
    return exprs


def _append_str(queries: list[str], value: object) -> None:
    if isinstance(value, str):
        queries.append(value)


def _collect_panel_queries(items: list[object], queries: list[str]) -> None:
    for panel in items:
        if not isinstance(panel, dict):
            continue
        for target in panel.get("targets", []):
            if isinstance(target, dict):
                _append_str(queries, target.get("expr"))
        nested = panel.get("panels")
        if isinstance(nested, list):
            _collect_panel_queries(nested, queries)


def _collect_templating_queries(templating: object, queries: list[str]) -> None:
    if not isinstance(templating, dict):
        return
    variables = templating.get("list")
    if not isinstance(variables, list):
        return
    for var in variables:
        if not isinstance(var, dict):
            continue
        query = var.get("query")
        if isinstance(query, dict):
            _append_str(queries, query.get("query"))
        else:
            _append_str(queries, query)


def extract_dashboard_queries(dashboard: dict[str, object]) -> list[str]:
    queries: list[str] = []
    panels = dashboard.get("panels")
    if isinstance(panels, list):
        _collect_panel_queries(panels, queries)
    _collect_templating_queries(dashboard.get("templating"), queries)
    return queries


def _strip_yaml_comment(value: str) -> str:
    stripped = value.strip()
    if stripped.startswith(("'", '"')):
        return stripped
    return stripped.split(" #", 1)[0].strip()


def _yaml_lookup(lines: list[str], path: tuple[str, ...]) -> tuple[str | None, list[str]]:
    """Return ``(inline_value, child_lines)`` for a dotted YAML mapping ``path``."""
    scope = lines
    for idx, key in enumerate(path):
        key_re = re.compile(rf"^(\s*){re.escape(key)}:\s*(.*)$")
        found_at: int | None = None
        key_indent = 0
        inline = ""
        scope_indent: int | None = None
        for pos, line in enumerate(scope):
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            indent = len(line) - len(line.lstrip(" "))
            if scope_indent is None:
                scope_indent = indent
            if indent != scope_indent:
                continue
            match = key_re.match(line)
            if match:
                found_at = pos
                key_indent = len(match.group(1))
                inline = _strip_yaml_comment(match.group(2))
                break
        if found_at is None:
            return None, []
        children: list[str] = []
        for line in scope[found_at + 1 :]:
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                children.append(line)
                continue
            if len(line) - len(line.lstrip(" ")) <= key_indent:
                break
            children.append(line)
        if idx == len(path) - 1:
            return inline, children
        scope = children
    return None, []


def _parse_yaml_list(inline: str | None, children: list[str]) -> list[str] | None:
    """Return items when the YAML value is a flow ``[...]`` or block ``- item`` list, else None."""
    if inline:
        if not (inline.startswith("[") and inline.endswith("]")):
            return None
        inner = inline[1:-1].strip()
        return [item.strip().strip("'\"") for item in inner.split(",") if item.strip()] if inner else []
    items: list[str] = []
    for line in children:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if not stripped.startswith("- "):
            return None
        items.append(_strip_yaml_comment(stripped[2:]).strip("'\""))
    return items if items else None


def _parse_alert_rules(text: str) -> list[dict[str, str]]:
    """Parse minimal fields from PrometheusRule ``- alert:`` blocks."""
    lines = text.splitlines()
    rules: list[dict[str, str]] = []
    alert_re = re.compile(r"^(\s*)-\s+alert:\s*(.*)$")
    idx = 0
    while idx < len(lines):
        match = alert_re.match(lines[idx])
        if not match:
            idx += 1
            continue
        base_indent = len(match.group(1))
        name = _strip_yaml_comment(match.group(2)).strip("'\"")
        block: list[str] = [f"{' ' * (base_indent + 2)}alert: {name}"]
        idx += 1
        while idx < len(lines):
            line = lines[idx]
            stripped = line.strip()
            if stripped and not stripped.startswith("#") and len(line) - len(line.lstrip(" ")) <= base_indent:
                break
            block.append(line)
            idx += 1
        expr_inline, expr_children = _yaml_lookup(block, ("expr",))
        expr_value = (
            "\n".join(expr_children).strip()
            if expr_inline in BLOCK_SCALARS
            else (expr_inline or "").strip("'\"")
        )
        rules.append(
            {
                "alert": name,
                "expr": expr_value,
                "for": (_yaml_lookup(block, ("for",))[0] or "").strip("'\""),
                "severity": (_yaml_lookup(block, ("labels", "severity"))[0] or "").strip("'\""),
                "summary": (_yaml_lookup(block, ("annotations", "summary"))[0] or "").strip("'\""),
                "description": (_yaml_lookup(block, ("annotations", "description"))[0] or "").strip("'\""),
            }
        )
    return rules


def known_zeta_env_patterns() -> tuple[set[str], list[re.Pattern[str]]]:
    """Derive valid ``ZETA_*`` environment variable names from module configuration metadata."""
    exact: set[str] = set()
    indexed: list[re.Pattern[str]] = []
    for module in METADATA_MODULES:
        for entry in json.loads(read(f"{module}/{METADATA}")).get("properties", []):
            env_name = entry["name"].upper().replace(".", "_").replace("-", "_")
            exact.add(env_name)
            if str(entry.get("type", "")).startswith("java.util.List"):
                indexed.append(re.compile(rf"^{re.escape(env_name)}_\d+$"))
    return exact, indexed


class RepoContractsTest(unittest.TestCase):
    def test_wire_golden_hex_vectors_are_valid(self) -> None:
        valid_tags = parse_wire_frame_tags()
        hex_files = sorted(WIRE_GOLDEN_DIR.glob("*.hex"))
        self.assertTrue(hex_files, "Expected wire-golden/*.hex fixtures")
        for path in hex_files:
            with self.subTest(vector=path.name):
                raw = parse_hex_bytes(path.read_text(encoding="utf-8"), path.name)
                if path.name == "bad-unknown-tag.hex":
                    self.assertNotIn(raw[0], valid_tags)
                elif not path.name.startswith("bad-"):
                    self.assertIn(raw[0], valid_tags)

    def test_spring_configuration_metadata_is_valid_and_unique(self) -> None:
        owners: dict[str, str] = {}
        for module in METADATA_MODULES:
            path = f"{module}/{METADATA}"
            props = json.loads(read(path)).get("properties")
            self.assertIsInstance(props, list, path)
            self.assertTrue(props, f"Empty properties list in {path}")
            for entry in props:
                name = entry.get("name")
                for key in ("name", "description"):
                    value = entry.get(key)
                    self.assertTrue(isinstance(value, str) and value.strip(), f"Blank {key} for {name} in {path}")
                if "type" in entry:
                    value = entry["type"]
                    self.assertTrue(isinstance(value, str) and value.strip(), f"Blank type for {name} in {path}")
                self.assertNotIn(name, owners, f"Duplicate property {name} in {path} and {owners.get(name)}")
                owners[name] = path

    def test_worker_packaging_and_kubernetes_contracts(self) -> None:
        worker_pom_text = read("worker/pom.xml")
        worker_pom = ElementTree.fromstring(worker_pom_text)
        self.assertIn("exec", harness.find_texts(worker_pom, ".//classifier"))
        boot_plugins = [
            plugin
            for plugin in harness.find_all(worker_pom, ".//plugin")
            if harness.find_text(plugin, "artifactId") == "spring-boot-maven-plugin"
        ]
        self.assertEqual(len(boot_plugins), 1, "worker/pom.xml must declare spring-boot-maven-plugin once")
        self.assertEqual(
            harness.find_text(boot_plugins[0], "configuration/attach"),
            "false",
            "worker/pom.xml must keep the repackaged exec jar unattached",
        )
        self.assertNotIn(
            "<zeta.publish.skip>true</zeta.publish.skip>",
            worker_pom_text,
            "worker/pom.xml must inherit publishing from root pom.xml",
        )

        jar = worker_smoke.EXEC_JAR_TEMPLATE.format
        dockerfile = read("worker/Dockerfile")
        self.assertIn(f"target/{jar(version='*')}", dockerfile)
        self.assertIn("jarmode=tools", dockerfile)
        self.assertIn("extract --layers", dockerfile)
        self.assertIn("-XX:MaxRAMPercentage=65 -XX:MaxDirectMemorySize=256m -XX:+ExitOnOutOfMemoryError", dockerfile)

        self.assertTrue((REPO_ROOT / "worker/docker-compose.build.yml").is_file())
        self.assertFalse((REPO_ROOT / "worker/.env").exists(), "worker/.env must stay deleted")
        self.assertFalse((REPO_ROOT / "jitpack.yml").exists(), "jitpack.yml must stay deleted")

        k8s = read("worker/kubernetes.yaml")
        self.assertNotIn("namespace: demo", k8s)
        self.assertNotIn("kind: Namespace", k8s)

        publish_yml = read(".github/workflows/publish.yml")
        self.assertIn(f"worker/target/{jar(version='${VERSION}')}", publish_yml)
        self.assertIn("release-assets/*", publish_yml)

    def test_workflow_scripts_and_maven_profiles_exist(self) -> None:
        profiles = pom_profiles()
        self.assertTrue(workflows(), "Expected GitHub workflow files")
        for name, text in workflows():
            with self.subTest(workflow=name):
                for rel_script in sorted(set(SCRIPT_REF_RE.findall(text))):
                    self.assertTrue((REPO_ROOT / rel_script).is_file(), f"{name} references missing {rel_script}")
                for profile in sorted(profile_args(text)):
                    self.assertIn(profile, profiles, f"{name} references unknown Maven profile -P{profile}")

    def test_every_workflow_job_has_timeout_minutes_and_checkout_hardening(self) -> None:
        self.assertTrue(workflows(), "Expected GitHub workflow files")
        for name, text in workflows():
            jobs = parse_workflow_jobs(text)
            with self.subTest(workflow=name):
                self.assertTrue(jobs, f"{name}: no jobs parsed")
            for job, body in jobs.items():
                with self.subTest(workflow=name, job=job):
                    self.assertRegex(
                        body,
                        r"(?m)^    timeout-minutes:\s*[1-9]\d*\s*$",
                        f"{name}:{job} is missing job-level timeout-minutes",
                    )
                    checkout_count = body.count("actions/checkout@")
                    self.assertEqual(
                        body.count("persist-credentials: false"),
                        checkout_count,
                        f"{name}:{job} must set persist-credentials: false on every checkout",
                    )

    def test_junit_platform_properties_consistent_and_no_jqwik_none(self) -> None:
        contents: dict[str, dict[str, str]] = {}
        for module in JUNIT_PROP_MODULES:
            text = read(f"{module}/src/test/resources/junit-platform.properties")
            self.assertNotIn("jqwik.database=none", text, f"{module} sets literal jqwik.database=none")
            self.assertIn("jqwik.database=target/jqwik-database", text)
            contents[module] = parse_kv(text)
        distinct = {tuple(sorted(item.items())) for item in contents.values()}
        self.assertEqual(len(distinct), 1, f"Drifted junit-platform.properties: {list(contents)}")
        expected = contents[JUNIT_PROP_MODULES[0]]
        self.assertIn("junit.jupiter.execution.parallel.enabled", expected)

        root_text = read("pom.xml")
        self.assertNotIn("jqwik.database=none", root_text)
        self.assertNotIn("jqwik.database=${project.build.directory}", root_text)
        self.assertEqual(root_text.count("jqwik.database=target/jqwik-database"), 2)

        properties = {
            node.tag.rpartition("}")[2]: (node.text or "").strip()
            for node in harness.find_all(root_pom(), "properties/*")
        }

        def resolve(pairs: dict[str, str]) -> dict[str, str]:
            resolved: dict[str, str] = {}
            for key, value in pairs.items():
                if value.startswith("${") and value.endswith("}"):
                    self.assertIn(value[2:-1], properties, f"Unresolved property {value} in {key}")
                    value = properties[value[2:-1]]
                resolved[key] = value
            return resolved

        plugin_params: dict[str, dict[str, str]] = {}
        for plugin in harness.find_all(root_pom(), ".//plugin"):
            artifact_id = harness.find_text(plugin, "artifactId")
            params = harness.find_text(plugin, ".//configurationParameters")
            if artifact_id in SUREFIRE_FAILSAFE and params and artifact_id not in plugin_params:
                plugin_params[artifact_id] = parse_kv(params)
        self.assertEqual(set(plugin_params), SUREFIRE_FAILSAFE, "Surefire and Failsafe must mirror the properties")
        for artifact_id, parsed in plugin_params.items():
            self.assertEqual(
                resolve(parsed),
                resolve(expected),
                f"{artifact_id} configurationParameters diverge from junit-platform.properties",
            )

    def test_error_prone_and_nullaway_gate_contract(self) -> None:
        root_text = read("pom.xml")
        required_fragments = [
            "-XepDisableAllChecks",
            "-Xep:GuardedBy:ERROR",
            "-Xep:FutureReturnValueIgnored:ERROR",
            "-Xep:LockNotBeforeTry:ERROR",
            "-Xep:WaitNotInLoop:ERROR",
            "-Xep:SynchronizeOnNonFinalField:ERROR",
            "-Xep:DoubleCheckedLocking:ERROR",
            "-Xep:EqualsHashCode:ERROR",
            "-Xep:CollectionIncompatibleType:ERROR",
            "-Xep:ReturnValueIgnored:ERROR",
            "-Xep:OperatorPrecedence:ERROR",
            "-Xep:BadShiftAmount:ERROR",
            "-Xep:IdentityBinaryExpression:ERROR",
            "-Xep:SelfAssignment:ERROR",
            "-Xep:SelfComparison:ERROR",
            "-Xep:SelfEquals:ERROR",
            "-Xep:FallThrough:ERROR",
            "-Xep:InfiniteRecursion:ERROR",
            "-Xep:FormatString:ERROR",
            "-Xep:MissingOverride:ERROR",
            "-Xep:UnusedVariable:ERROR",
            "-Xep:NullAway:${nullaway.severity}",
            "-XepOpt:NullAway:JSpecifyMode=true",
            "-XepOpt:NullAway:CheckOptionalEmptiness=true",
            "-XepOpt:NullAway:TreatGeneratedAsUnannotated=true",
            "-XepOpt:NullAway:AcknowledgeRestrictiveAnnotations=true",
            "<nullaway.severity>ERROR</nullaway.severity>",
            "<id>default-compile</id>",
            "<id>default-testCompile</id>",
            "-Xep:NullAway:OFF",
            "<version>[21.0.8,)</version>",
        ]
        for fragment in required_fragments:
            with self.subTest(fragment=fragment):
                self.assertIn(fragment, root_text)
        self.assertNotIn("-XepExcludedPaths", root_text, "Use default-compile/default-testCompile split instead")

        jvm_config = read(".mvn/jvm.config")
        self.assertIn("--add-exports jdk.compiler/com.sun.tools.javac.api=ALL-UNNAMED", jvm_config)
        self.assertIn("--add-opens jdk.compiler/com.sun.tools.javac.comp=ALL-UNNAMED", jvm_config)

        lombok_config = read("lombok.config")
        self.assertIn("config.stopBubbling = true", lombok_config)
        self.assertIn("lombok.addLombokGeneratedAnnotation = true", lombok_config)

    def test_publish_workflow_release_safety_contract(self) -> None:
        publish_text = read(".github/workflows/publish.yml")
        for fragment in (
            "mvn -T 1C verify --no-transfer-progress",
            'python3 -m unittest discover -s scripts -p "test_*.py" -v',
            "environment: release",
            "environment: maven-central",
            "platforms: linux/amd64,linux/arm64",
            "provenance: mode=max",
            "sbom: true",
            "mkdir -p release-assets",
            "(cd release-assets && sha256sum * > ../SHA256SUMS.txt)",
            "release-assets/*",
            "SHA256SUMS.txt",
            "server-id: github",
            "server-username:",
            "server-password:",
            "scripts/verify_release.py",
            "scripts/worker_smoke.py --mode docker",
            "permissions: {}",
            "REF_NAME: ${{ github.ref_name }}",
            "POM_VERSION",
            "-P artifacts,github-packages",
            "-P release deploy -pl .,common,transport-grpc,worker -am",
        ):
            with self.subTest(fragment=fragment):
                self.assertIn(fragment, publish_text)

        ci_text = read(".github/workflows/ci.yml")
        self.assertIn("-P release -pl .,common,transport-grpc,worker -am", ci_text)

        root_text = read("pom.xml")
        for fragment in (
            "<gpg.skip>${zeta.publish.skip}</gpg.skip>",
            "<skipPublishing>${zeta.publish.skip}</skipPublishing>",
            "<skip>${zeta.publish.skip}</skip>",
        ):
            with self.subTest(pom_fragment=fragment):
                self.assertIn(fragment, root_text)

        self.assertNotIn('worker/.env', publish_text)
        self.assertNotIn('${PKDIR}/lib/', publish_text)

        for block in extract_run_blocks(publish_text):
            self.assertNotIn(
                "${{ github.ref_name }}",
                block,
                "Never interpolate github.ref_name directly inside a run: script; pass it through env:",
            )

        self.assertIn("flatten-maven-plugin", profile_plugin_artifacts("artifacts"))
        for plugin in (
            "flatten-maven-plugin",
            "maven-source-plugin",
            "maven-javadoc-plugin",
            "maven-gpg-plugin",
            "central-publishing-maven-plugin",
        ):
            with self.subTest(plugin=plugin):
                self.assertIn(plugin, profile_plugin_artifacts("release"))

        jobs = parse_workflow_jobs(publish_text)
        self.assertIn("verify", jobs)
        self.assertIn("publish", jobs)
        self.assertIn("needs: verify", jobs["publish"])
        self.assertIn("github.event_name == 'push'", jobs["publish"])
        self.assertIn("startsWith(github.ref, 'refs/tags/v')", jobs["publish"])
        self.assertEqual(publish_text.count("Verify tag matches pom.xml version"), 1)
        self.assertIn("Verify tag matches pom.xml version", jobs["verify"])
        self.assertIn("github.ref_type == 'tag'", jobs["verify"])
        self.assertIn("aquasecurity/trivy-action@", jobs["verify"])

        self.assertIn("publish-central", jobs)
        central = jobs["publish-central"]
        self.assertIn("needs: verify", central)
        self.assertIn("github.event_name == 'push'", central)
        self.assertIn("startsWith(github.ref, 'refs/tags/v')", central)
        self.assertIn("contents: read", central)
        self.assertNotIn("contents: write", central)
        self.assertNotIn("packages: write", central)
        for fragment in (
            "server-id: central",
            "CENTRAL_USERNAME",
            "CENTRAL_PASSWORD",
            "GPG_PRIVATE_KEY",
            "MAVEN_GPG_PASSPHRASE",
            "deploy -pl .,common,transport-grpc,worker",
        ):
            with self.subTest(fragment=fragment):
                self.assertIn(fragment, central)
        self.assertNotIn("gpg.passphrase=", publish_text)
        self.assertNotIn("maven.javadoc.skip", publish_text)
        files_block = re.search(r"(?ms)^          files:\s*\|\n((?:            .+\n)+)", jobs["publish"])
        self.assertIsNotNone(files_block, "publish job missing release files block")
        assert files_block is not None
        self.assertNotIn("common/target/", files_block.group(1))
        self.assertNotIn("transport-grpc/target/", files_block.group(1))
        self.assertNotIn("worker/target/", files_block.group(1))

    def test_release_version_parity(self) -> None:
        version = harness.pom_version(REPO_ROOT / "pom.xml")
        compose_match = re.search(r"ZETA_WORKER_TAG:-([^}]+)\}", read("worker/docker-compose.yml"))
        self.assertIsNotNone(compose_match, "worker/docker-compose.yml missing ZETA_WORKER_TAG default")
        assert compose_match is not None
        self.assertEqual(compose_match.group(1).strip(), version, "docker-compose.yml default tag drift")

        self.assertIn(
            f"image: ghcr.io/hyshmily/zeta-worker:{version}",
            read("worker/kubernetes.yaml"),
            "worker/kubernetes.yaml image tag drift",
        )

        for readme in ("README.md", "README.zh.md"):
            text = read(readme)
            for artifact_id in ("zeta", "zeta-transport-grpc", "zeta-worker"):
                self.assertRegex(
                    text,
                    rf"<artifactId>{re.escape(artifact_id)}</artifactId>\s*<version>{re.escape(version)}</version>",
                    f"{readme} Maven snippet version drift for {artifact_id}",
                )
            self.assertIn(f"ghcr.io/hyshmily/zeta-worker:{version}", text, f"{readme} Docker tag drift")
            self.assertIn(f"zeta-worker-{version}-exec.jar", text, f"{readme} exec-jar version drift")

        for deploy_doc in ("docs/DEPLOY.md", "docs/DEPLOY.zh.md"):
            self.assertRegex(
                read(deploy_doc),
                rf"<artifactId>zeta-worker</artifactId>\s*<version>{re.escape(version)}</version>",
                f"{deploy_doc} Maven snippet version drift for zeta-worker",
            )

        for module in harness.reactor_modules():
            pom = ElementTree.parse(REPO_ROOT / module / "pom.xml").getroot()
            parent_version = harness.find_text(pom, "parent/version")
            self.assertEqual(parent_version, version, f"{module}/pom.xml parent version drift")

    def test_reactor_module_parity(self) -> None:
        block = re.search(r"MODULES\s*=\s*List\.of\((.*?)\);", read(TEST_HYGIENE), re.S)
        self.assertIsNotNone(block, "Could not parse TestHygieneTest.MODULES")
        assert block is not None
        self.assertEqual(
            set(harness.reactor_modules()),
            set(re.findall(r'"([^"]+)"', block.group(1))),
            "root pom.xml <modules> drift from TestHygieneTest.MODULES",
        )

    def test_docs_profiles_match_pom_profiles(self) -> None:
        profiles = pom_profiles()
        referenced: set[str] = set()
        for name in ("docs/TESTING.md", "AGENTS.md"):
            for profile in sorted(profile_args(read(name))):
                referenced.add(profile)
                self.assertIn(profile, profiles, f"{name} references unknown Maven profile -P{profile}")
        self.assertEqual(
            (profiles - INTERNAL_PROFILES) - referenced,
            set(),
            "Every user-facing Maven profile in pom.xml must be documented in docs/TESTING.md or AGENTS.md",
        )

    def test_verify_release_internal_artifacts_match_non_published_modules(self) -> None:
        non_published = set(harness.reactor_modules()) - set(verify_release.PUBLISHED_MODULES)
        expected = {harness.pom_artifact_id(REPO_ROOT / module / "pom.xml") for module in non_published}
        self.assertEqual(verify_release.INTERNAL_ARTIFACTS, expected)

    def test_markdown_relative_links_and_anchors(self) -> None:
        anchor_cache: dict[pathlib.Path, set[str]] = {}
        broken: list[str] = []
        for md in markdown_files():
            rel_md = md.relative_to(REPO_ROOT).as_posix()
            for lineno, line in enumerate(strip_fenced_code(md.read_text(encoding="utf-8")), 1):
                cleaned = INLINE_CODE_RE.sub("", line)
                for raw_target in MD_LINK_RE.findall(cleaned):
                    target = raw_target.strip()
                    if not target or target.startswith("mailto:") or (
                        "://" in target and target.split("://", 1)[0] in {"http", "https"}
                    ):
                        continue
                    path_part, _, frag = target.partition("#")
                    dest = md if not path_part else (md.parent / path_part).resolve()
                    if not dest.exists():
                        broken.append(f"{rel_md}:{lineno} -> missing path {target}")
                        continue
                    if frag and dest.is_file() and dest.suffix.lower() == ".md":
                        anchors = anchor_cache.setdefault(dest, markdown_anchors(dest))
                        if frag not in anchors:
                            broken.append(f"{rel_md}:{lineno} -> missing anchor #{frag} in {dest.relative_to(REPO_ROOT).as_posix()}")
        self.assertEqual(broken, [], "Broken Markdown links/anchors:\n" + "\n".join(broken))

    def test_markdown_table_column_counts(self) -> None:
        bad: list[str] = []
        for md in markdown_files():
            rel_md = md.relative_to(REPO_ROOT).as_posix()
            for start_line, rows in parse_md_tables(md.read_text(encoding="utf-8")):
                expected = len(rows[0])
                for offset, row in enumerate(rows[1:], 1):
                    if len(row) != expected:
                        bad.append(f"{rel_md}:{start_line + offset} has {len(row)} columns, expected {expected}")
        self.assertEqual(bad, [], "Malformed Markdown tables:\n" + "\n".join(bad))

    def test_en_zh_doc_parity(self) -> None:
        for en_rel, zh_rel in DOC_PAIR_FILES:
            with self.subTest(pair=(en_rel, zh_rel)):
                en_text, zh_text = read(en_rel), read(zh_rel)
                self.assertEqual(heading_signature(en_text), heading_signature(zh_text), f"Heading mismatch: {en_rel} vs {zh_rel}")
                en_tables = [len(rows) for _, rows in parse_md_tables(en_text)]
                zh_tables = [len(rows) for _, rows in parse_md_tables(zh_text)]
                self.assertEqual(en_tables, zh_tables, f"Table shape mismatch: {en_rel} vs {zh_rel}")
                if en_rel in ("docs/CONFIG.md", "docs/MONITOR.md"):
                    self.assertEqual(
                        table_backtick_first_col(en_text),
                        table_backtick_first_col(zh_text),
                        f"Key/meter mismatch: {en_rel} vs {zh_rel}",
                    )

    def test_metadata_properties_documented_in_config(self) -> None:
        en_props = table_backtick_first_col(read("docs/CONFIG.md"))
        zh_props = table_backtick_first_col(read("docs/CONFIG.zh.md"))
        missing: list[str] = []
        for module in METADATA_MODULES:
            path = f"{module}/{METADATA}"
            for entry in json.loads(read(path)).get("properties", []):
                name = entry["name"]
                if name not in en_props and f"{name}[]" not in en_props:
                    missing.append(f"{name} missing from docs/CONFIG.md ({path})")
                if name not in zh_props and f"{name}[]" not in zh_props:
                    missing.append(f"{name} missing from docs/CONFIG.zh.md ({path})")
        self.assertEqual(missing, [], "Undocumented metadata properties:\n" + "\n".join(missing))

    def test_micrometer_meters_documented_in_monitor(self) -> None:
        en_meters = table_backtick_first_col(read("docs/MONITOR.md"))
        zh_meters = table_backtick_first_col(read("docs/MONITOR.zh.md"))
        registered: dict[str, set[str]] = {}
        for rel in METER_SOURCES:
            for name in METER_NAME_RE.findall(read(rel)):
                registered.setdefault(name, set()).add(rel)
        self.assertTrue(registered, "No zeta.* Micrometer meters parsed from source files")
        missing: list[str] = []
        for name in sorted(registered):
            owners = ", ".join(sorted(registered[name]))
            if name not in en_meters:
                missing.append(f"{name} missing from docs/MONITOR.md ({owners})")
            if name not in zh_meters:
                missing.append(f"{name} missing from docs/MONITOR.zh.md ({owners})")
        self.assertEqual(missing, [], "Undocumented Micrometer meters:\n" + "\n".join(missing))

    def test_helm_chart_version_parity(self) -> None:
        version = harness.pom_version(REPO_ROOT / "pom.xml")
        chart = (HELM_CHART_DIR / "Chart.yaml").read_text(encoding="utf-8")
        version_match = re.search(r"(?m)^version:\s*['\"]?([^'\"\s]+)['\"]?\s*$", chart)
        app_version_match = re.search(r"(?m)^appVersion:\s*['\"]?([^'\"\s]+)['\"]?\s*$", chart)
        self.assertIsNotNone(version_match, "Chart.yaml missing version")
        self.assertIsNotNone(app_version_match, "Chart.yaml missing appVersion")
        assert version_match is not None and app_version_match is not None
        self.assertEqual(version_match.group(1), version, "Chart.yaml version drift")
        self.assertEqual(app_version_match.group(1), version, "Chart.yaml appVersion drift")

        for rel in ("values.yaml", "templates/statefulset.yaml"):
            text = (HELM_CHART_DIR / rel).read_text(encoding="utf-8")
            for fragment in PSS_REQUIRED_FRAGMENTS:
                with self.subTest(file=rel, fragment=fragment):
                    self.assertIn(fragment, text, f"{rel} missing PSS restricted fragment {fragment!r}")

    def test_observability_metrics_match_registered_meters(self) -> None:
        registered = registered_prometheus_metrics()
        self.assertTrue(registered, "No Prometheus metrics derived from common/ and worker/ sources")

        alert_exprs = extract_alert_exprs(read(OBSERVABILITY_ALERTS))
        self.assertTrue(alert_exprs, f"No expr entries parsed from {OBSERVABILITY_ALERTS}")
        dashboard = json.loads(read(OBSERVABILITY_DASHBOARD))
        dashboard_queries = extract_dashboard_queries(dashboard)
        self.assertTrue(dashboard_queries, f"No queries parsed from {OBSERVABILITY_DASHBOARD}")

        referenced: list[tuple[str, str]] = []
        for expr in alert_exprs:
            for metric in PROM_METRIC_RE.findall(QUOTED_STR_RE.sub("", expr)):
                referenced.append((OBSERVABILITY_ALERTS, metric))
        for query in dashboard_queries:
            for metric in PROM_METRIC_RE.findall(QUOTED_STR_RE.sub("", query)):
                referenced.append((OBSERVABILITY_DASHBOARD, metric))

        self.assertTrue(referenced, "No zeta_* metric identifiers extracted from observability pack")
        unknown = sorted({f"{src}: {metric}" for src, metric in referenced if metric not in registered})
        self.assertEqual(unknown, [], "Unknown Prometheus metrics in observability pack:\n" + "\n".join(unknown))

    def test_changelog_contains_current_version(self) -> None:
        version = harness.pom_version(REPO_ROOT / "pom.xml")
        changelog = read("CHANGELOG.md")
        self.assertRegex(
            changelog,
            rf"(?m)^## \[{re.escape(version)}\](?:\s|$)",
            f"CHANGELOG.md missing heading for version {version}",
        )

    def test_worker_application_yml_probes_and_exposure(self) -> None:
        self.assertFalse(
            (REPO_ROOT / "worker/src/main/resources/application.yml").exists(),
            "worker/src/main/resources/application.yml must not sit at classpath root",
        )
        self.assertFalse(
            (REPO_ROOT / "worker/src/main/resources/logback-spring.xml").exists(),
            "worker/src/main/resources/logback-spring.xml must not sit at classpath root",
        )
        self.assertTrue(
            (REPO_ROOT / "worker/src/main/resources/META-INF/zeta-worker/logback-spring.xml").is_file(),
            "worker/src/main/resources/META-INF/zeta-worker/logback-spring.xml must exist",
        )
        lines = read("worker/src/main/resources/META-INF/zeta-worker/application.yml").splitlines()
        exposure_inline, exposure_children = _yaml_lookup(
            lines, ("management", "endpoints", "web", "exposure", "include")
        )
        self.assertIsNotNone(exposure_inline, "application.yml missing management.endpoints.web.exposure.include")
        exposure_list = _parse_yaml_list(exposure_inline, exposure_children)
        if exposure_list is not None:
            exposed = set(exposure_list)
        else:
            exposed = {item.strip().strip("'\"") for item in (exposure_inline or "").split(",") if item.strip()}
        self.assertTrue(
            {"health", "prometheus"}.issubset(exposed),
            f"management.endpoints.web.exposure.include must expose health and prometheus, got {sorted(exposed)}",
        )

        probes_enabled, _ = _yaml_lookup(lines, ("management", "endpoint", "health", "probes", "enabled"))
        self.assertEqual(
            (probes_enabled or "").lower(),
            "true",
            "management.endpoint.health.probes.enabled must be true",
        )

        for group, required_indicator in (("liveness", "livenessState"), ("readiness", "readinessState")):
            with self.subTest(group=group):
                inline, children = _yaml_lookup(lines, ("management", "endpoint", "health", "group", group, "include"))
                items = _parse_yaml_list(inline, children)
                self.assertIsNotNone(
                    items,
                    f"management.endpoint.health.group.{group}.include must be a YAML list",
                )
                assert items is not None
                self.assertIn(required_indicator, items)

    def test_prometheus_alerts_structure(self) -> None:
        rules = _parse_alert_rules(read(OBSERVABILITY_ALERTS))
        self.assertTrue(rules, f"No alert rules parsed from {OBSERVABILITY_ALERTS}")
        seen_names: set[str] = set()
        for rule in rules:
            name = rule["alert"]
            with self.subTest(alert=name):
                for field_name in ("alert", "expr", "for", "severity", "summary", "description"):
                    self.assertTrue(
                        rule[field_name].strip(),
                        f"Alert {name!r} missing non-empty {field_name}",
                    )
                self.assertNotIn(name, seen_names, f"Duplicate alert name: {name}")
                seen_names.add(name)

    def test_helm_statefulset_env_names_valid(self) -> None:
        statefulset = (HELM_CHART_DIR / "templates/statefulset.yaml").read_text(encoding="utf-8")
        raw_env_names = re.findall(
            r"""(?m)^\s*-\s+name:\s*['"]?(ZETA_[A-Z0-9_]+(?:\{\{[^}]*\}\})?)['"]?\s*$""",
            statefulset,
        )
        env_names = [re.sub(r"\{\{[^}]*\}\}", "0", name) for name in raw_env_names]
        self.assertTrue(env_names, "No ZETA_* env vars parsed from Helm statefulset.yaml")
        exact, indexed = known_zeta_env_patterns()
        invalid = sorted(
            {
                name
                for name in env_names
                if name not in exact and not any(pattern.match(name) for pattern in indexed)
            }
        )
        self.assertEqual(invalid, [], "Unknown ZETA_* env vars in Helm statefulset.yaml: " + ", ".join(invalid))

    def test_dependabot_and_ci_k8s_validate_contracts(self) -> None:
        dependabot_path = REPO_ROOT / ".github/dependabot.yml"
        self.assertTrue(dependabot_path.is_file(), ".github/dependabot.yml must exist")
        dependabot = dependabot_path.read_text(encoding="utf-8")
        for ecosystem in ("maven", "github-actions", "docker", "npm"):
            with self.subTest(ecosystem=ecosystem):
                self.assertRegex(
                    dependabot,
                    rf"""(?m)^\s*-\s+package-ecosystem:\s*['"]?{re.escape(ecosystem)}['"]?\s*$""",
                    f".github/dependabot.yml missing package-ecosystem: {ecosystem}",
                )

        ci_jobs = parse_workflow_jobs(read(".github/workflows/ci.yml"))
        self.assertIn("k8s-validate", ci_jobs, ".github/workflows/ci.yml missing k8s-validate job")
        k8s_job = ci_jobs["k8s-validate"]
        for fragment in ("azure/setup-helm@", "kubeconform", "scripts/verify_helm.py"):
            with self.subTest(fragment=fragment):
                self.assertIn(fragment, k8s_job, f"ci.yml:k8s-validate missing {fragment!r}")

    def test_examples_standalone_poms_and_version_parity(self) -> None:
        version = harness.pom_version(REPO_ROOT / "pom.xml")
        reactor = set(harness.reactor_modules())
        expected_examples = {
            "standalone": "zeta",
            "cluster-compose": "zeta-transport-grpc",
            "worker-nacos": "zeta-worker",
        }
        for name, expected_artifact in expected_examples.items():
            rel = f"examples/{name}"
            pom_path = REPO_ROOT / rel / "pom.xml"
            with self.subTest(example=name):
                self.assertTrue(pom_path.is_file(), f"Missing {rel}/pom.xml")
                self.assertNotIn(rel, reactor, f"{rel} must stay outside root pom.xml <modules>")
                pom = ElementTree.parse(pom_path).getroot()
                props = {
                    node.tag.rpartition("}")[2]: (node.text or "").strip()
                    for node in harness.find_all(pom, "properties/*")
                }

                def resolve_prop(raw: str | None) -> str | None:
                    if raw and raw.startswith("${") and raw.endswith("}"):
                        return props.get(raw[2:-1])
                    return raw

                self.assertEqual(
                    resolve_prop(harness.find_text(pom, "version")),
                    version,
                    f"{rel}/pom.xml project version drift",
                )
                zeta_deps: dict[str, str | None] = {}
                for dep in harness.find_all(pom, "dependencies/dependency"):
                    if harness.find_text(dep, "groupId") == "io.github.hyshmily":
                        artifact_id = harness.find_text(dep, "artifactId")
                        if artifact_id:
                            zeta_deps[artifact_id] = resolve_prop(harness.find_text(dep, "version"))
                self.assertIn(expected_artifact, zeta_deps, f"{rel}/pom.xml missing {expected_artifact} dependency")
                for artifact_id, dep_version in zeta_deps.items():
                    self.assertEqual(dep_version, version, f"{rel}/pom.xml version drift for {artifact_id}")

    def test_tracked_text_files_obey_gitattributes_lf(self) -> None:
        gitattributes = read(".gitattributes")
        self.assertIn("* text=auto eol=lf", gitattributes)
        crlf_patterns: list[str] = []
        binary_patterns: list[str] = []
        for raw in gitattributes.splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or line.startswith("*"):
                continue
            parts = line.split()
            pattern, attrs = parts[0], set(parts[1:])
            if "binary" in attrs:
                binary_patterns.append(pattern)
            elif "eol=crlf" in attrs:
                crlf_patterns.append(pattern)

        result = subprocess.run(
            ["git", "ls-files", "--eol"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        violations: list[str] = []
        for line in result.stdout.splitlines():
            info, sep, rel_path = line.partition("\t")
            if not sep:
                continue
            name = pathlib.PurePosixPath(rel_path).name
            if any(fnmatch.fnmatch(name, pat) for pat in binary_patterns + crlf_patterns):
                continue
            if "i/crlf" in info:
                violations.append(f"{rel_path} ({info.strip()})")
        self.assertEqual(violations, [], "Tracked text files with CRLF in index:\n" + "\n".join(violations))


if __name__ == "__main__":
    unittest.main()
