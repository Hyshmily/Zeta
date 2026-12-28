#!/usr/bin/env python3
"""Smoke test for the standalone Zeta Worker JAR or Docker image (stdlib only)."""

from __future__ import annotations

import argparse
import contextlib
import http.client
import json
import math
import os
import pathlib
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable

import harness

FATAL_ERROR_RE = re.compile(
    r"\bERROR\b.*("
    r"Application run failed|Failed to start|BeanCreationException|BindException|"
    r"PortInUseException|UnsatisfiedDependencyException|UnsupportedClassVersionError|"
    r"NoClassDefFoundError|OutOfMemoryError|Error starting ApplicationContext"
    r")"
)
EXEC_JAR_TEMPLATE = "zeta-worker-{version}-exec.jar"
LIVENESS = "/actuator/health/liveness"
READINESS = "/actuator/health/readiness"
PROMETHEUS = "/actuator/prometheus"
POLL_INTERVAL_S = 0.25
STOP_EXIT_CODES = frozenset({0, 143})

# Returns None while the Worker runs, its exit code once it has exited.
Exited = Callable[[], int | None]


def free_ports(count: int) -> list[int]:
    """Reserve ``count`` distinct loopback ports by holding every socket open until all are bound."""
    with contextlib.ExitStack() as stack:
        socks = [stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) for _ in range(count)]
        for sock in socks:
            sock.bind(("127.0.0.1", 0))
        ports = [int(sock.getsockname()[1]) for sock in socks]
    return ports


def locate_worker_jar(root: pathlib.Path) -> pathlib.Path:
    version = harness.pom_version(root / "worker" / "pom.xml")
    jar = root / "worker" / "target" / EXEC_JAR_TEMPLATE.format(version=version)
    if not jar.is_file():
        raise FileNotFoundError(f"Worker exec jar {jar.relative_to(root).as_posix()} (version {version}) not found")
    return jar


def check_alive(exited: Exited | None, what: str) -> None:
    """Fail fast instead of waiting out the startup deadline when the Worker already exited."""
    if exited is not None:
        code = exited()
        if code is not None:
            raise RuntimeError(f"Worker exited early with code {code} while waiting for {what}")


def _http_opener() -> urllib.request.OpenerDirector:
    return urllib.request.build_opener(urllib.request.ProxyHandler({}))


def is_health_up(body: str) -> bool:
    try:
        data = json.loads(body)
    except json.JSONDecodeError:
        return False
    return isinstance(data, dict) and data.get("status") == "UP"


def wait_for_up(port: int, path: str, deadline: float, exited: Exited | None = None) -> str:
    """Poll a health endpoint until it reports UP; one attempt is always made, even past ``deadline``."""
    return wait_for_http_up(f"http://127.0.0.1:{port}", path, deadline, exited)


def wait_for_http_up(base_url: str, path: str, deadline: float, exited: Exited | None = None) -> str:
    """Poll ``base_url + path`` until it returns HTTP 200 with JSON ``status == 'UP'``."""
    url = base_url.rstrip("/") + path
    opener = _http_opener()
    while True:
        check_alive(exited, url)
        try:
            with opener.open(url, timeout=2.0) as resp:
                body = resp.read().decode("utf-8", errors="replace")
            if resp.status == 200 and is_health_up(body):
                return body
            last_error = f"status={resp.status}, body={body!r}"
        except urllib.error.HTTPError as exc:
            last_error = str(exc)
            exc.close()
        except (OSError, http.client.HTTPException) as exc:
            last_error = str(exc)
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Probe {url} did not report UP before the startup deadline: {last_error}")
        time.sleep(POLL_INTERVAL_S)


def wait_for_metrics(base_url: str, deadline: float) -> str:
    """Poll ``/actuator/prometheus`` until it returns HTTP 200 with Zeta Worker metrics."""
    url = base_url.rstrip("/") + PROMETHEUS
    opener = _http_opener()
    while True:
        try:
            with opener.open(url, timeout=2.0) as resp:
                body = resp.read().decode("utf-8", errors="replace")
            if resp.status == 200 and "zeta_worker" in body:
                return body
            last_error = f"status={resp.status}, missing zeta_worker metrics"
        except urllib.error.HTTPError as exc:
            last_error = str(exc)
            exc.close()
        except (OSError, http.client.HTTPException) as exc:
            last_error = str(exc)
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Metrics probe {url} failed before deadline: {last_error}")
        time.sleep(POLL_INTERVAL_S)


def parse_host_port(addr: str) -> tuple[str, int]:
    """Parse ``host:port`` or ``[ipv6]:port`` into ``(host, port)``."""
    value = addr.strip()
    if value.startswith("["):
        end = value.find("]")
        if end < 0 or end + 1 >= len(value) or value[end + 1] != ":":
            raise ValueError(f"Invalid IPv6 host:port address: {addr!r}")
        host, port_text = value[1:end], value[end + 2 :]
    elif ":" in value:
        host, port_text = value.rsplit(":", 1)
    else:
        raise ValueError(f"Expected host:port address: {addr!r}")
    port = int(port_text)
    if not host or not (1 <= port <= 65535):
        raise ValueError(f"Invalid host or port in address: {addr!r}")
    return host, port


def wait_for_tcp(port: int, deadline: float, exited: Exited | None = None, host: str = "127.0.0.1") -> None:
    """Poll until ``host:port`` accepts a connection; one attempt is always made."""
    while True:
        check_alive(exited, f"TCP port {port}")
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return
        except OSError as exc:
            last_error = str(exc)
        if time.monotonic() >= deadline:
            raise TimeoutError(f"TCP probe {host}:{port} not accepting before the startup deadline: {last_error}")
        time.sleep(POLL_INTERVAL_S)


def run_verify_mode(http_url: str, grpc_addr: str, timeout_s: float) -> None:
    """Verify a running Worker's liveness, readiness, Prometheus metrics, and gRPC TCP listener."""
    parsed = urllib.parse.urlsplit(http_url.strip())
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"Expected http(s):// URL for --http, got {http_url!r}")
    host, grpc_port = parse_host_port(grpc_addr)
    base_url = f"{parsed.scheme}://{parsed.netloc}{parsed.path.rstrip('/')}"
    deadline = time.monotonic() + timeout_s
    wait_for_http_up(base_url, LIVENESS, deadline)
    wait_for_http_up(base_url, READINESS, deadline)
    wait_for_metrics(base_url, deadline)
    wait_for_tcp(grpc_port, deadline, host=host)
    print(f"[smoke:verify] {base_url} health+prometheus UP, gRPC {host}:{grpc_port} accepting connections")


def wait_for_startup(http_port: int, grpc_port: int, timeout_s: float, exited: Exited) -> None:
    """Wait for liveness, readiness and the gRPC listener, all within one ``timeout_s`` budget."""
    deadline = time.monotonic() + timeout_s
    wait_for_up(http_port, LIVENESS, deadline, exited)
    wait_for_up(http_port, READINESS, deadline, exited)
    wait_for_tcp(grpc_port, deadline, exited)


def assert_no_fatal_errors(logs: str) -> None:
    bad_lines = [line for line in logs.splitlines() if FATAL_ERROR_RE.search(line)]
    if bad_lines:
        raise AssertionError("Fatal startup ERROR detected:\n" + "\n".join(bad_lines))


def request_graceful_stop(proc: subprocess.Popen[bytes], http_port: int) -> str:
    if os.name == "nt":
        # HotSpot treats CTRL_BREAK_EVENT as SIGQUIT (thread dump, no exit), and proc.terminate is a
        # hard TerminateProcess that skips shutdown hooks. Trigger Actuator shutdown instead.
        url = f"http://127.0.0.1:{http_port}/actuator/shutdown"
        request = urllib.request.Request(url, method="POST")
        with _http_opener().open(request, timeout=5.0) as resp:
            if resp.status != 200:
                raise AssertionError(f"POST {url} returned HTTP {resp.status}")
        return "POST /actuator/shutdown"
    proc.send_signal(signal.SIGTERM)
    return "SIGTERM"


def allowed_stop_exit_codes() -> frozenset[int]:
    return STOP_EXIT_CODES if os.name == "nt" else STOP_EXIT_CODES | {-signal.SIGTERM}


def run_process_mode(root: pathlib.Path, timeout_s: float, stop_timeout_s: float) -> None:
    jar = locate_worker_jar(root)
    java = harness.resolve_java()
    http_port, grpc_port = free_ports(2)

    with tempfile.TemporaryDirectory(prefix="zeta-worker-smoke-") as tmp:
        log_path = pathlib.Path(tmp) / "worker.log"
        cmd = [
            java,
            "-jar",
            str(jar),
            f"--server.port={http_port}",
            f"--zeta.transport.port={grpc_port}",
            "--zeta.app-name=smoke-app",
            "--zeta.worker.node-id=smoke-worker",
            f"--zeta.worker.epoch-file={pathlib.Path(tmp) / 'worker.epoch'}",
            "--zeta.worker.defaults.hot-qps=10",
            "--zeta.worker.defaults.cool-qps=1",
            "--zeta.worker.defaults.cool-for=2s",
        ]
        if os.name == "nt":
            cmd.extend(
                [
                    "--management.endpoints.web.exposure.include=health,shutdown",
                    "--management.endpoint.shutdown.access=unrestricted",
                ]
            )
        with log_path.open("wb") as log:
            proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
            try:
                wait_for_startup(http_port, grpc_port, timeout_s, proc.poll)
                print(f"[smoke:process] liveness and readiness UP on HTTP {http_port}, gRPC {grpc_port} listening")
                print(f"[smoke:process] requested graceful stop via {request_graceful_stop(proc, http_port)}")
                try:
                    code = proc.wait(timeout=stop_timeout_s)
                except subprocess.TimeoutExpired:
                    raise AssertionError(f"Worker did not exit within {stop_timeout_s}s after the stop signal") from None
                assert_no_fatal_errors(log_path.read_text(encoding="utf-8", errors="replace"))
                allowed = allowed_stop_exit_codes()
                if code not in allowed:
                    raise AssertionError(f"Unexpected Worker exit code {code} (allowed: {sorted(allowed)})")
                print(f"[smoke:process] clean exit (code={code})")
            except BaseException:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5.0)
                output = log_path.read_text(encoding="utf-8", errors="replace")
                if output:
                    print(output, file=sys.stderr)
                raise


def docker(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    """Run ``docker <args>``; a checked failure raises with the captured output, which is otherwise lost."""
    result = subprocess.run(
        ["docker", *args], capture_output=True, text=True, encoding="utf-8", errors="replace", check=False
    )
    if check and result.returncode != 0:
        output = (result.stdout + result.stderr).strip()
        raise RuntimeError(f"docker {' '.join(args)} failed with exit code {result.returncode}:\n{output}")
    return result


def container_exit_code(container: str) -> int | None:
    """Return the container's exit code once it has exited, None while it runs or cannot be inspected."""
    state = docker("inspect", "-f", "{{.State.Status}} {{.State.ExitCode}}", container, check=False).stdout.split()
    return int(state[1]) if len(state) == 2 and state[0] in {"exited", "dead"} else None


def container_logs(container: str) -> str:
    result = docker("logs", container, check=False)
    return "" if result.returncode else (result.stdout + "\n" + result.stderr).strip()


def run_docker_mode(
    root: pathlib.Path,
    image: str,
    timeout_s: float,
    stop_timeout_s: float,
    remove_image: bool,
) -> None:
    http_port, grpc_port = free_ports(2)
    container = f"zeta-worker-smoke-{os.getpid()}-{http_port}"
    try:
        print(f"[smoke:docker] building {image} from {root / 'worker'}")
        docker("build", "-t", image, str(root / "worker"))
        docker(
            "run",
            "-d",
            "--name",
            container,
            "--read-only",
            "--tmpfs",
            "/tmp",
            "--tmpfs",
            "/var/lib/zeta:uid=10001,gid=10001,mode=0755",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges:true",
            "-p",
            f"127.0.0.1:{http_port}:8080",
            "-p",
            f"127.0.0.1:{grpc_port}:9090",
            "-e",
            "ZETA_APP_NAME=smoke-app",
            "-e",
            "ZETA_WORKER_NODE_ID=smoke-worker",
            image,
        )
        wait_for_startup(http_port, grpc_port, timeout_s, lambda: container_exit_code(container))

        user = docker("exec", container, "whoami").stdout.strip()
        if user != "zeta":
            raise AssertionError(f"Expected container user 'zeta', got {user!r}")
        assert_no_fatal_errors(container_logs(container))
        print(f"[smoke:docker] user={user}, liveness and readiness UP on {http_port}, gRPC {grpc_port} listening")

        docker("stop", "-t", str(max(1, math.ceil(stop_timeout_s))), container)
        code = container_exit_code(container)
        if code not in STOP_EXIT_CODES:
            raise AssertionError(f"Container exited with code {code} after graceful stop (expected 0 or 143)")
        print(f"[smoke:docker] stopped cleanly (exit code {code})")
    except BaseException:
        logs = container_logs(container)
        if logs:
            print(f"--- docker logs {container} ---\n{logs}\n--- end docker logs ---", file=sys.stderr)
        raise
    finally:
        docker("rm", "-f", container, check=False)
        if remove_image:
            docker("rmi", "-f", image, check=False)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Smoke test or verify a Zeta Worker process, container, or endpoint")
    parser.add_argument("--mode", choices=("process", "docker", "verify"), default="process")
    parser.add_argument("--timeout", type=float, default=30.0, help="Total startup/probe timeout in seconds")
    parser.add_argument("--stop-timeout", type=float, default=15.0, help="Graceful shutdown timeout in seconds")
    parser.add_argument("--image", default="zeta-worker:smoke", help="Docker image tag (--mode docker)")
    parser.add_argument("--remove-image", action="store_true", help="Remove built Docker image after test")
    parser.add_argument("--http", default="http://127.0.0.1:8080", help="Worker management HTTP base URL (--mode verify)")
    parser.add_argument("--grpc", default="127.0.0.1:9090", help="Worker gRPC host:port (--mode verify)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.mode == "process":
        run_process_mode(harness.ROOT, args.timeout, args.stop_timeout)
    elif args.mode == "docker":
        run_docker_mode(harness.ROOT, args.image, args.timeout, args.stop_timeout, args.remove_image)
    else:
        run_verify_mode(args.http, args.grpc, args.timeout)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
