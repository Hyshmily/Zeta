#!/usr/bin/env python3
"""Validate Zeta's Helm chart and raw Kubernetes manifests via helm and kubeconform."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
from typing import Sequence

import harness

try:
    import yaml as _yaml  # type: ignore[import-not-found]
except ImportError:
    _yaml = None

CHART_REL = pathlib.Path("deploy/helm/zeta-worker")
RAW_MANIFEST_REL = pathlib.Path("worker/kubernetes.yaml")
DEFAULT_K8S_VERSION = "1.31.0"
RELEASE_NAME = "zeta-worker"
CRD_SCHEMA_LOCATION = (
    "https://raw.githubusercontent.com/datreeio/CRDs-catalog/"
    "b2fda0af6c83ddb67f0f3190d0170c5daac622e6/"
    "{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"
)
KEY_LINE_RE = re.compile(r"""^(?:"(?:\\.|[^"\\])*"|'(?:''|[^'])*'|[A-Za-z0-9_.*-]+)\s*:(?:\s+(.*))?$""")
BLOCK_SCALAR_RE = re.compile(r"^[|>][+-]?\d*$")
DOC_SEP_RE = re.compile(r"(?m)^---\s*$")


@dataclass(frozen=True)
class Scenario:
    name: str
    values_yaml: str
    required_fragments: tuple[str, ...] = ()
    forbidden_fragments: tuple[str, ...] = ()
    required_app_keys: tuple[str, ...] = ()


SCENARIOS: tuple[Scenario, ...] = (
    Scenario(
        name="single-tenant-default",
        values_yaml="""appName: order-service
rules:
  defaults:
    hot-qps: 1000
    cool-qps: 100
  rules:
    - id: hot-orders
      match: "orders:*"
      hot-qps: 2000
""",
        required_fragments=(
            "kind: StatefulSet",
            "kind: ConfigMap",
            "kind: Service",
            "kind: PodDisruptionBudget",
            "kind: NetworkPolicy",
            "volumeClaimTemplates:",
            'value: "order-service"',
            "ZETA_GROUP",
            'value: "default"',
        ),
        forbidden_fragments=("kind: ServiceMonitor",),
        required_app_keys=("zeta:", "worker:", "defaults:", "rules:", "hot-orders"),
    ),
    Scenario(
        name="single-tenant-rules-list",
        values_yaml="""appName: order-service
rules:
  - id: hot-orders
    match: "orders:*"
    hot-qps: 1500
    cool-qps: 150
persistence:
  enabled: false
pdb:
  enabled: false
""",
        required_fragments=("kind: StatefulSet", "emptyDir: {}"),
        forbidden_fragments=("volumeClaimTemplates:", "kind: PersistentVolumeClaim", "kind: PodDisruptionBudget"),
        required_app_keys=("zeta:", "worker:", "rules:", "hot-orders"),
    ),
    Scenario(
        name="multi-tenant",
        values_yaml="""group: payments
auth:
  existingSecret: zeta-auth
tls:
  enabled: true
  existingSecret: zeta-worker-tls
  trustCertKey: ca.crt
tenants:
  order-service:
    allowed-client-identities:
      - "spiffe://cluster.local/ns/orders/sa/order-service"
    defaults:
      hot-qps: 800
      cool-qps: 80
    rules:
      - id: orders-prefix
        match: "orders:*"
        hot-qps: 1500
  payment-service:
    allowed-client-identities:
      - "spiffe://cluster.local/ns/payments/sa/payment-service"
    defaults:
      hot-qps: 500
      cool-qps: 50
    rules:
      - id: payments-prefix
        match: "payments:*"
        hot-qps: 900
""",
        required_fragments=(
            "kind: StatefulSet",
            "kind: ConfigMap",
            "ZETA_GROUP",
            'value: "payments"',
            "ZETA_TRANSPORT_AUTH_TOKENS_0",
            "ZETA_TRANSPORT_TLS_ENABLED",
            "ZETA_TRANSPORT_TLS_TRUST_CERT",
        ),
        required_app_keys=(
            "zeta:",
            "worker:",
            "tenants:",
            "order-service:",
            "payment-service:",
            "allowed-client-identities:",
            "defaults:",
            "rules:",
        ),
    ),
    Scenario(
        name="tls-pem-mtls",
        values_yaml="""tls:
  enabled: true
  existingSecret: zeta-worker-tls
  trustCertKey: ca.crt
  allowedClientIdentities:
    - "spiffe://cluster.local/ns/orders/sa/order-service"
auth:
  existingSecret: zeta-auth
  secondarySecretKey: auth-token-next
""",
        required_fragments=(
            "ZETA_TRANSPORT_TLS_ENABLED",
            "ZETA_TRANSPORT_TLS_CERT_CHAIN",
            "ZETA_TRANSPORT_TLS_PRIVATE_KEY",
            "ZETA_TRANSPORT_TLS_TRUST_CERT",
            "/etc/zeta/tls/ca.crt",
            "ZETA_TRANSPORT_TLS_ALLOWED_CLIENT_IDENTITIES_0",
            "spiffe://cluster.local/ns/orders/sa/order-service",
            "ZETA_TRANSPORT_AUTH_TOKENS_0",
            "ZETA_TRANSPORT_AUTH_TOKENS_1",
            "auth-token-next",
            "/etc/zeta/tls",
        ),
        forbidden_fragments=("ZETA_TRANSPORT_TLS_BUNDLE",),
    ),
    Scenario(
        name="tls-ssl-bundle",
        values_yaml="""tls:
  enabled: true
  bundle: zeta-grpc
""",
        required_fragments=(
            "ZETA_TRANSPORT_TLS_ENABLED",
            "ZETA_TRANSPORT_TLS_BUNDLE",
            "zeta-grpc",
        ),
        forbidden_fragments=("/etc/zeta/tls", "ZETA_TRANSPORT_TLS_CERT_CHAIN", "ZETA_TRANSPORT_TLS_PRIVATE_KEY"),
    ),
    Scenario(
        name="servicemonitor-and-networkpolicy",
        values_yaml="""serviceMonitor:
  enabled: true
  labels:
    release: kube-prometheus-stack
networkPolicy:
  enabled: true
  monitoringNamespace: observability
  appNamespaceSelector:
    matchLabels:
      team: orders
""",
        required_fragments=(
            "kind: ServiceMonitor",
            "release: kube-prometheus-stack",
            "kind: NetworkPolicy",
            'kubernetes.io/metadata.name: "observability"',
            "team: orders",
        ),
    ),
)


def resolve_tool(name: str, explicit: str | None) -> str:
    if explicit:
        return explicit
    found = shutil.which(name)
    if found:
        return found
    raise FileNotFoundError(f"Could not locate required tool '{name}' on PATH.")


def build_lint_cmd(helm: str, chart_dir: pathlib.Path) -> list[str]:
    return [helm, "lint", "--strict", str(chart_dir)]


def build_template_cmd(helm: str, chart_dir: pathlib.Path, values_file: pathlib.Path) -> list[str]:
    return [helm, "template", RELEASE_NAME, str(chart_dir), "-f", str(values_file)]


def build_kubeconform_cmd(
    kubeconform: str,
    kubernetes_version: str,
    *,
    manifest_file: pathlib.Path | None = None,
    with_crd_schemas: bool = False,
    crd_schema_location: str = CRD_SCHEMA_LOCATION,
) -> list[str]:
    cmd = [kubeconform, "-strict", "-summary", "-kubernetes-version", kubernetes_version]
    if with_crd_schemas:
        cmd.extend(["-schema-location", "default", "-schema-location", crd_schema_location])
    if manifest_file is not None:
        cmd.append(str(manifest_file))
    return cmd


def _run(cmd: Sequence[str], *, stdin_text: str | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        list(cmd),
        input=stdin_text,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )


def _format_failure(label: str, proc: subprocess.CompletedProcess[str]) -> str:
    detail = "\n".join(part.strip() for part in (proc.stdout, proc.stderr) if part.strip())
    return f"{label} failed (exit {proc.returncode})" + (f":\n{detail}" if detail else "")


def extract_configmap_application_yml(rendered: str) -> str | None:
    """Return the decoded ``data.application.yml`` block from the rendered ConfigMap document."""
    for doc in DOC_SEP_RE.split(rendered):
        if not re.search(r"(?m)^kind:\s*ConfigMap\s*$", doc):
            continue
        lines = doc.splitlines()
        for idx, line in enumerate(lines):
            match = re.match(r"^(\s*)application\.yml:\s*([|>][+-]?\d*)\s*$", line)
            if not match:
                continue
            key_indent = len(match.group(1))
            block_lines: list[str] = []
            for body_line in lines[idx + 1 :]:
                if not body_line.strip():
                    block_lines.append("")
                    continue
                indent = len(body_line) - len(body_line.lstrip(" "))
                if indent <= key_indent:
                    break
                block_lines.append(body_line)
            non_empty_indents = [
                len(item) - len(item.lstrip(" ")) for item in block_lines if item.strip()
            ]
            if not non_empty_indents:
                return ""
            strip_indent = min(non_empty_indents)
            return "\n".join(item[strip_indent:] if item.strip() else "" for item in block_lines).strip()
    return None


def _strip_inline_comment(value: str) -> str:
    quote: str | None = None
    escaped = False
    for idx, ch in enumerate(value):
        if escaped:
            escaped = False
            continue
        if quote == '"' and ch == "\\":
            escaped = True
            continue
        if quote is not None:
            if ch == quote:
                quote = None
            continue
        if ch in ('"', "'"):
            quote = ch
        elif ch == "#" and (idx == 0 or value[idx - 1].isspace()):
            return value[:idx].rstrip()
    return value.rstrip()


def _check_inline_delimiters(value: str) -> str | None:
    quote: str | None = None
    escaped = False
    stack: list[str] = []
    pairs = {"[": "]", "{": "}"}
    for ch in value:
        if escaped:
            escaped = False
            continue
        if quote == '"' and ch == "\\":
            escaped = True
            continue
        if quote is not None:
            if ch == quote:
                quote = None
            continue
        if ch in ('"', "'"):
            quote = ch
        elif ch in pairs:
            stack.append(pairs[ch])
        elif ch in ("]", "}"):
            if not stack or stack.pop() != ch:
                return f"unbalanced closing '{ch}'"
    if quote is not None:
        return f"unclosed quote {quote!r}"
    if stack:
        return f"unclosed delimiter expecting {stack[-1]!r}"
    return None


def validate_yaml_structure(text: str) -> list[str]:
    """Validate YAML syntax using PyYAML when present, plus strict stdlib indentation checks."""
    errors: list[str] = []
    if _yaml is not None:
        try:
            parsed = _yaml.safe_load(text)
            if parsed is not None and not isinstance(parsed, dict):
                errors.append(f"application.yml root must be a mapping, got {type(parsed).__name__}")
        except Exception as exc:  # pragma: no cover - PyYAML absent in stdlib-only environments
            errors.append(f"PyYAML parse error: {exc}")
        return errors

    stripped_doc = text.strip()
    if not stripped_doc or stripped_doc == "{}":
        return []

    # Stack entries are (indent, kind):
    # - 'map': regular mapping (rejects same-indent '- ').
    # - 'seq': indented sequence (rejects same-indent 'key:').
    # - 'map_key': mapping whose last key had no inline value (allows same-indent '- ' per YAML/toYaml).
    # - 'map_seq': same-indent sequence opened under 'map_key'; a following 'key:' ends it and resumes 'map'.
    stack: list[tuple[int, str]] = []
    block_scalar_indent: int | None = None
    expect_child = False

    for lineno, raw in enumerate(text.splitlines(), 1):
        if not raw.strip():
            continue
        leading = raw[: len(raw) - len(raw.lstrip(" \t"))]
        if "\t" in leading:
            errors.append(f"line {lineno}: tab character in indentation")
            continue
        indent = len(leading)
        content = raw[indent:]
        if content.startswith("#"):
            continue

        if block_scalar_indent is not None:
            if indent > block_scalar_indent:
                continue
            block_scalar_indent = None

        is_seq = content == "-" or content.startswith("- ")
        if not stack:
            if indent != 0:
                errors.append(f"line {lineno}: unexpected leading indentation {indent}")
                continue
            if is_seq:
                errors.append("application.yml root must be a mapping, got list")
                break
            stack.append((indent, "map"))
        else:
            top_indent, top_kind = stack[-1]
            if indent > top_indent:
                if not expect_child:
                    errors.append(f"line {lineno}: unexpected indent {indent} after scalar at indent {top_indent}")
                    continue
                if top_kind == "map_key":
                    stack[-1] = (top_indent, "map")
                stack.append((indent, "seq" if is_seq else "map"))
            else:
                if indent < top_indent:
                    while stack and stack[-1][0] > indent:
                        stack.pop()
                    if not stack or stack[-1][0] != indent:
                        errors.append(f"line {lineno}: indentation {indent} does not match any outer block")
                        continue
                cur_kind = stack[-1][1]
                if is_seq:
                    if cur_kind == "map_key":
                        stack[-1] = (indent, "map_seq")
                    elif cur_kind not in ("seq", "map_seq"):
                        errors.append(f"line {lineno}: sequence item misaligned with mapping at indent {indent}")
                        continue
                else:
                    if cur_kind == "seq":
                        errors.append(f"line {lineno}: mapping entry misaligned with sequence at indent {indent}")
                        continue
                    if cur_kind in ("map_key", "map_seq"):
                        stack[-1] = (indent, "map")

        expect_child = False
        if is_seq:
            item = content[1:].strip()
            if not item or item.startswith("#"):
                expect_child = True
                continue
            item_no_comment = _strip_inline_comment(item)
            key_match = KEY_LINE_RE.match(item_no_comment)
            if key_match:
                inline = (key_match.group(1) or "").strip()
                if not inline:
                    expect_child = True
                elif BLOCK_SCALAR_RE.match(inline):
                    block_scalar_indent = indent
                else:
                    err = _check_inline_delimiters(inline)
                    if err:
                        errors.append(f"line {lineno}: {err}")
                    expect_child = True
            else:
                err = _check_inline_delimiters(item_no_comment)
                if err:
                    errors.append(f"line {lineno}: {err}")
            continue

        body = _strip_inline_comment(content)
        key_match = KEY_LINE_RE.match(body)
        if not key_match:
            errors.append(f"line {lineno}: invalid mapping entry {content!r}")
            continue
        inline = (key_match.group(1) or "").strip()
        if not inline:
            expect_child = True
            stack[-1] = (indent, "map_key")
        elif BLOCK_SCALAR_RE.match(inline):
            block_scalar_indent = indent
        else:
            err = _check_inline_delimiters(inline)
            if err:
                errors.append(f"line {lineno}: {err}")
    return errors


def check_rendered_scenario(scenario: Scenario, rendered: str) -> list[str]:
    errors: list[str] = []
    if "<no value>" in rendered:
        errors.append(f"[{scenario.name}] rendered manifest leaked '<no value>'")
    for fragment in scenario.required_fragments:
        if fragment not in rendered:
            errors.append(f"[{scenario.name}] missing expected fragment: {fragment!r}")
    for fragment in scenario.forbidden_fragments:
        if fragment in rendered:
            errors.append(f"[{scenario.name}] contains forbidden fragment: {fragment!r}")

    app_yml = extract_configmap_application_yml(rendered)
    if app_yml is None:
        errors.append(f"[{scenario.name}] could not extract ConfigMap data.application.yml")
    else:
        for err in validate_yaml_structure(app_yml):
            errors.append(f"[{scenario.name}] invalid application.yml: {err}")
        for key in scenario.required_app_keys:
            if key not in app_yml:
                errors.append(f"[{scenario.name}] application.yml missing expected key/value: {key!r}")
    return errors


def verify(
    root: pathlib.Path,
    *,
    helm: str,
    kubeconform: str,
    kubernetes_version: str = DEFAULT_K8S_VERSION,
    crd_schema_location: str = CRD_SCHEMA_LOCATION,
    runner=_run,
) -> list[str]:
    chart_dir = root / CHART_REL
    raw_manifest = root / RAW_MANIFEST_REL
    errors: list[str] = []

    lint_proc = runner(build_lint_cmd(helm, chart_dir))
    if lint_proc.returncode != 0:
        errors.append(_format_failure("helm lint", lint_proc))
    else:
        print(f"PASS: helm lint --strict {CHART_REL.as_posix()}")

    raw_proc = runner(build_kubeconform_cmd(kubeconform, kubernetes_version, manifest_file=raw_manifest))
    if raw_proc.returncode != 0:
        errors.append(_format_failure(f"kubeconform {RAW_MANIFEST_REL.as_posix()}", raw_proc))
    else:
        print(f"PASS: kubeconform {RAW_MANIFEST_REL.as_posix()} ({raw_proc.stdout.strip()})")

    with tempfile.TemporaryDirectory(prefix="zeta-helm-verify-") as tmpdir:
        tmp_path = pathlib.Path(tmpdir)
        for scenario in SCENARIOS:
            values_file = tmp_path / f"{scenario.name}.yaml"
            values_file.write_text(scenario.values_yaml, encoding="utf-8", newline="\n")

            tpl_proc = runner(build_template_cmd(helm, chart_dir, values_file))
            if tpl_proc.returncode != 0:
                errors.append(_format_failure(f"helm template [{scenario.name}]", tpl_proc))
                continue

            rendered = tpl_proc.stdout
            kc_proc = runner(
                build_kubeconform_cmd(
                    kubeconform,
                    kubernetes_version,
                    with_crd_schemas=True,
                    crd_schema_location=crd_schema_location,
                ),
                stdin_text=rendered,
            )
            if kc_proc.returncode != 0:
                errors.append(_format_failure(f"kubeconform [{scenario.name}]", kc_proc))
                continue

            scenario_errors = check_rendered_scenario(scenario, rendered)
            if scenario_errors:
                errors.extend(scenario_errors)
            else:
                print(f"PASS: scenario [{scenario.name}] ({kc_proc.stdout.strip()})")

    return errors


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Lint and schema-validate Zeta Helm chart and Kubernetes manifests.")
    parser.add_argument("--helm", default=None, help="Path to helm binary (defaults to PATH lookup).")
    parser.add_argument("--kubeconform", default=None, help="Path to kubeconform binary (defaults to PATH lookup).")
    parser.add_argument(
        "--kubernetes-version",
        default=DEFAULT_K8S_VERSION,
        help=f"Target Kubernetes version for kubeconform (default: {DEFAULT_K8S_VERSION}).",
    )
    parser.add_argument(
        "--crd-schema-location",
        default=CRD_SCHEMA_LOCATION,
        help="CRD schema location template or local directory passed to kubeconform.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        helm = resolve_tool("helm", args.helm)
        kubeconform = resolve_tool("kubeconform", args.kubeconform)
    except FileNotFoundError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1

    errors = verify(
        harness.ROOT,
        helm=helm,
        kubeconform=kubeconform,
        kubernetes_version=args.kubernetes_version,
        crd_schema_location=args.crd_schema_location,
    )
    for err in errors:
        print(f"FAIL: {err}", file=sys.stderr)
    if errors:
        return 1
    print(f"PASS: validated Helm chart ({len(SCENARIOS)} scenarios) and {RAW_MANIFEST_REL.as_posix()}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
