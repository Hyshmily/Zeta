#!/usr/bin/env python3
"""Stdlib-only demo driver exercising HOT -> peer prewarm -> keep-warm -> invalidate -> COOL."""

from __future__ import annotations

import concurrent.futures
import json
import sys
import time
import urllib.error
import urllib.request

APP_1 = "http://127.0.0.1:8081"
APP_2 = "http://127.0.0.1:8082"

# Bypass system HTTP(S) proxy settings for local loopback traffic.
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def request_json(url: str, method: str = "GET", payload: dict | None = None) -> dict | None:
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    headers = {} if data is None else {"Content-Type": "application/json"}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with OPENER.open(req, timeout=5) as resp:
        body = resp.read().decode("utf-8")
        return json.loads(body) if body else None


def wait_until(label: str, timeout_s: float, check) -> object:
    deadline = time.monotonic() + timeout_s
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except Exception as exc:
            last_err = exc
        time.sleep(0.25)
    detail = f" (last error: {last_err})" if last_err else ""
    raise TimeoutError(f"Timed out waiting for {label}{detail}")


def burst_reads(base_url: str, item_id: str, count: int) -> None:
    url = f"{base_url}/items/{item_id}"

    def fetch(_: int) -> None:
        request_json(url)

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(fetch, range(count)))


def main() -> int:
    app1 = sys.argv[1] if len(sys.argv) > 1 else APP_1
    app2 = sys.argv[2] if len(sys.argv) > 2 else APP_2
    item_id = f"hot-{int(time.time())}"

    print("[1/5] Waiting for app-1 and app-2 health plus 2 connected Workers...")

    def cluster_ready() -> bool:
        for url in (app1, app2):
            health = request_json(f"{url}/actuator/health")
            stats = request_json(f"{url}/stats")
            if not health or health.get("status") != "UP":
                return False
            if not stats or stats.get("aliveWorkers", 0) < 2:
                return False
        return True

    wait_until("both Apps healthy with 2 alive Workers", 60, cluster_ready)
    base_stats_2 = request_json(f"{app2}/stats")
    assert base_stats_2 is not None
    base_hits_2 = base_stats_2["cacheHits"]
    peek_before_2 = request_json(f"{app2}/items/{item_id}/peek")
    print(
        f"      app-2 before burst ({item_id}): resident={peek_before_2['resident']} "
        f"originLoads={base_stats_2['originLoads']}"
    )

    print(f"[2/5] Bursting GET {app1}/items/{item_id} until Worker broadcasts HOT...")
    deadline = time.monotonic() + 20
    loads_after_prewarm_2 = 0
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            burst_reads(app1, item_id, 32)
            peek1 = request_json(f"{app1}/items/{item_id}/peek")
            peek2 = request_json(f"{app2}/items/{item_id}/peek")
            # app-2 prewarms on HOT; its KeepWarm arms only after its first local read (local-read gate).
            if peek1["clusterHot"] and peek1["keepWarmArmed"] and peek2["clusterHot"] and peek2["resident"]:
                loads_after_prewarm_2 = peek2["originLoads"]
                print(
                    f"      app-1 clusterHot={peek1['clusterHot']} keepWarmArmed={peek1['keepWarmArmed']} "
                    f"originLoads={peek1['originLoads']}"
                )
                print(
                    f"      app-2 clusterHot={peek2['clusterHot']} resident={peek2['resident']} "
                    f"keepWarmArmed={peek2['keepWarmArmed']} originLoads={loads_after_prewarm_2}"
                )
                break
        except (urllib.error.URLError, TimeoutError) as exc:
            last_err = exc
        time.sleep(0.2)
    else:
        detail = f" (last error: {last_err})" if last_err else ""
        raise TimeoutError(f"HOT broadcast and peer prewarm did not converge within 20s{detail}")

    print("[3/5] Reading prewarmed item on app-2 (expecting L1 hit with zero extra origin load)...")
    item_on_2 = request_json(f"{app2}/items/{item_id}")
    stats_after_2 = request_json(f"{app2}/stats")
    if stats_after_2["originLoads"] != loads_after_prewarm_2:
        raise AssertionError(
            f"Expected app-2 originLoads to stay {loads_after_prewarm_2}, got {stats_after_2['originLoads']}"
        )
    if stats_after_2["cacheHits"] <= base_hits_2:
        raise AssertionError(
            f"Expected app-2 cacheHits to increase past {base_hits_2}, got {stats_after_2['cacheHits']}"
        )
    wait_until(
        "app-2 keepWarmArmed after first local read",
        5,
        lambda: request_json(f"{app2}/items/{item_id}/peek")["keepWarmArmed"],
    )
    peek_after_read_2 = request_json(f"{app2}/items/{item_id}/peek")
    print(
        f"      app-2 item={item_on_2} originLoads={stats_after_2['originLoads']} "
        f"cacheHits={stats_after_2['cacheHits']} keepWarmArmed={peek_after_read_2['keepWarmArmed']}"
    )

    print("[4/5] Updating item on app-1 and verifying cross-node invalidation on app-2...")
    updated = request_json(f"{app1}/items/{item_id}", method="PUT", payload={"name": "Updated by app-1"})
    wait_until(
        "app-2 resident entry evicted by sync INVALIDATE",
        5,
        lambda: not request_json(f"{app2}/items/{item_id}/peek")["resident"],
    )
    print(f"      app-1 wrote {updated}; app-2 peek confirmed resident=False")

    print("[5/5] Waiting for COOL broadcast (cool-for=10s)...")

    def both_cool() -> bool:
        p1 = request_json(f"{app1}/items/{item_id}/peek")
        p2 = request_json(f"{app2}/items/{item_id}/peek")
        return not p1["clusterHot"] and not p2["clusterHot"]

    wait_until("both Apps cool down", 25, both_cool)
    print("      PASS: both app-1 and app-2 returned to clusterHot=False")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        raise SystemExit(1)
