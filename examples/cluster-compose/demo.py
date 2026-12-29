#!/usr/bin/env python3
"""Stdlib-only demo driver proving HOT -> peer prewarm -> L1 hit -> KeepWarm -> invalidation -> COOL."""

from __future__ import annotations

import concurrent.futures
from dataclasses import dataclass
import json
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

APP_1 = "http://127.0.0.1:8081"
APP_2 = "http://127.0.0.1:8082"

# Bypass system HTTP(S) proxy settings for local loopback traffic.
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


@dataclass(frozen=True)
class CompositeCase:
    name: str
    path: str
    peek_path: str
    params: dict[str, str]
    expected_key: str

    def url(self, base: str, *, peek: bool = False) -> str:
        query = urllib.parse.urlencode(self.params)
        target = self.peek_path if peek else self.path
        return f"{base}{target}?{query}"

    @staticmethod
    def generation(value: object) -> int:
        if isinstance(value, list) and value and isinstance(value[0], dict):
            return int(value[0]["generation"])
        if isinstance(value, dict) and "generation" in value:
            return int(value["generation"])
        raise AssertionError(f"Cannot read generation from cached value: {value!r}")


def request_json(url: str, method: str = "GET", payload: dict | None = None) -> object:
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


def burst_url(url: str, count: int) -> None:
    def fetch(_: int) -> None:
        request_json(url)

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(fetch, range(count)))


def verify_items_lifecycle(app1: str, app2: str, item_id: str) -> None:
    print(f"[items] Bursting GET {app1}/items/{item_id} until HOT, prewarm, PUT invalidation, and COOL...")
    base_hits_2 = request_json(f"{app2}/stats")["cacheHits"]

    def items_hot() -> dict | None:
        burst_url(f"{app1}/items/{item_id}", 32)
        p1 = request_json(f"{app1}/items/{item_id}/peek")
        p2 = request_json(f"{app2}/items/{item_id}/peek")
        if p1["clusterHot"] and p1["keepWarmArmed"] and p2["clusterHot"] and p2["resident"]:
            return {"p1": p1, "p2": p2}
        return None

    hot = wait_until("items HOT and peer prewarm", 20, items_hot)
    loads_after_prewarm = hot["p2"]["originLoads"]

    item_2 = request_json(f"{app2}/items/{item_id}")
    stats_2 = request_json(f"{app2}/stats")
    if stats_2["originLoads"] != loads_after_prewarm:
        raise AssertionError(f"items app-2 originLoads changed on read: {loads_after_prewarm} -> {stats_2['originLoads']}")
    if stats_2["cacheHits"] <= base_hits_2:
        raise AssertionError(f"items app-2 cacheHits did not advance past {base_hits_2}: {stats_2['cacheHits']}")
    wait_until("items app-2 keepWarmArmed", 5, lambda: request_json(f"{app2}/items/{item_id}/peek")["keepWarmArmed"])
    print(f"        prewarm+hit OK item={item_2} originLoads={stats_2['originLoads']} cacheHits={stats_2['cacheHits']}")

    request_json(f"{app1}/items/{item_id}", method="PUT", payload={"name": "Updated by app-1"})
    wait_until("items app-2 evicted after PUT", 5, lambda: not request_json(f"{app2}/items/{item_id}/peek")["resident"])
    print("        cross-node PUT invalidation OK (app-2 resident=False)")

    wait_until(
        "items COOL on both apps",
        25,
        lambda: not request_json(f"{app1}/items/{item_id}/peek")["clusterHot"]
        and not request_json(f"{app2}/items/{item_id}/peek")["clusterHot"],
    )
    print("        items COOL OK")


def verify_composite_cases(app1: str, app2: str, cases: list[CompositeCase]) -> None:
    print("[composite 1/5] Confirming all 3 composite keys are cold on app-2...")
    for case in cases:
        peek2 = request_json(case.url(app2, peek=True))
        if peek2["key"] != case.expected_key or peek2["resident"] or peek2["clusterHot"]:
            raise AssertionError(f"{case.name} not cold on app-2 before burst: {peek2}")
        print(f"                {case.name}: key={peek2['key']} resident=False clusterHot=False")

    print("[composite 2/5] Bursting app-1 for all 3 composite keys until Worker promotes HOT & app-2 prewarms...")
    prewarmed: dict[str, dict] = {}
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        for case in cases:
            if case.name in prewarmed:
                continue
            burst_url(case.url(app1), 32)
            p1 = request_json(case.url(app1, peek=True))
            p2 = request_json(case.url(app2, peek=True))
            if p1["clusterHot"] and p2["clusterHot"] and p2["resident"]:
                prewarmed[case.name] = p2
                gen = case.generation(p2["value"])
                print(
                    f"                {case.name}: HOT + app-2 auto-prewarmed "
                    f"(key={p2['key']} loads={p2['keyOriginLoads']} gen={gen})"
                )
        if len(prewarmed) == len(cases):
            break
        time.sleep(0.2)
    else:
        missing = [case.name for case in cases if case.name not in prewarmed]
        raise TimeoutError(f"Composite HOT + peer prewarm timed out for: {missing}")

    print("[composite 3/5] Reading each prewarmed key once on app-2 (expecting L1 hit with 0 extra origin load)...")
    base_hits_2 = request_json(f"{app2}/stats")["cacheHits"]
    after_hit: dict[str, dict] = {}
    for case in cases:
        expected_loads = prewarmed[case.name]["keyOriginLoads"]
        value = request_json(case.url(app2))
        p2 = request_json(case.url(app2, peek=True))
        if p2["keyOriginLoads"] != expected_loads:
            raise AssertionError(
                f"{case.name} app-2 read missed L1: loads {expected_loads} -> {p2['keyOriginLoads']}"
            )
        if value != p2["value"]:
            raise AssertionError(f"{case.name} app-2 read value mismatch: {value} vs {p2['value']}")
        wait_until(
            f"{case.name} app-2 keepWarmArmed",
            5,
            lambda c=case: request_json(c.url(app2, peek=True))["keepWarmArmed"],
        )
        after_hit[case.name] = request_json(case.url(app2, peek=True))
        print(
            f"                {case.name}: L1 HIT ok loads={p2['keyOriginLoads']} "
            f"gen={case.generation(value)} keepWarmArmed=True"
        )
    hits_after_2 = request_json(f"{app2}/stats")["cacheHits"]
    if hits_after_2 < base_hits_2 + len(cases):
        raise AssertionError(f"Expected app-2 cacheHits >= {base_hits_2 + len(cases)}, got {hits_after_2}")

    print("[composite 4/5] Keeping keys HOT via app-1 only; proving 2 keepWarm cycles on app-2 (1 L1-hit read per cycle for local-read gate)...")
    stop_keep_hot = threading.Event()

    def keep_hot_on_app1() -> None:
        while not stop_keep_hot.is_set():
            for case in cases:
                try:
                    burst_url(case.url(app1), 4)
                except (urllib.error.URLError, TimeoutError):
                    pass
            stop_keep_hot.wait(0.25)

    feeder = threading.Thread(target=keep_hot_on_app1, daemon=True)
    feeder.start()
    try:
        # Cycle #1: initial read from step 3 already satisfied the local-read gate; wait with 0 app-2 reads.
        def cycle_refreshed(target_delta: int) -> bool:
            for case in cases:
                p2 = request_json(case.url(app2, peek=True))
                base_loads = after_hit[case.name]["keyOriginLoads"]
                base_gen = case.generation(after_hit[case.name]["value"])
                if not p2["resident"] or p2["keyOriginLoads"] < base_loads + target_delta:
                    return False
                if case.generation(p2["value"]) < base_gen + target_delta:
                    return False
            return True

        wait_until("app-2 keepWarm cycle #1 refresh", 15, lambda: cycle_refreshed(1))
        for case in cases:
            p2 = request_json(case.url(app2, peek=True))
            loads_before_gate_read = p2["keyOriginLoads"]
            # One L1-hit read satisfies KeepWarm's per-cycle local-read gate without incurring an origin load.
            val = request_json(case.url(app2))
            p2_after = request_json(case.url(app2, peek=True))
            if p2_after["keyOriginLoads"] != loads_before_gate_read:
                raise AssertionError(
                    f"{case.name} cycle #2 gate read missed L1: {loads_before_gate_read} -> {p2_after['keyOriginLoads']}"
                )
            print(
                f"                {case.name}: cycle #1 refreshed "
                f"(loads {after_hit[case.name]['keyOriginLoads']} -> {loads_before_gate_read}, "
                f"gen={case.generation(val)}); gate L1-hit OK"
            )

        wait_until("app-2 keepWarm cycle #2 refresh", 15, lambda: cycle_refreshed(2))
        for case in cases:
            p2 = request_json(case.url(app2, peek=True))
            print(
                f"                {case.name}: cycle #2 refreshed "
                f"(loads {after_hit[case.name]['keyOriginLoads']} -> {p2['keyOriginLoads']}, "
                f"gen={case.generation(p2['value'])}, clusterHot={p2['clusterHot']})"
            )
    finally:
        stop_keep_hot.set()
        feeder.join(timeout=5)

    print("[composite 5/5] Stopping app-1 traffic; waiting for COOL and asserting 0 post-COOL keepWarm loads...")

    def all_cool() -> bool:
        for case in cases:
            p1 = request_json(case.url(app1, peek=True))
            p2 = request_json(case.url(app2, peek=True))
            if p1["clusterHot"] or p2["clusterHot"] or p2["keepWarmArmed"]:
                return False
        return True

    wait_until("all composite cases COOL and disarmed on app-2", 25, all_cool)
    cool_loads = {case.name: request_json(case.url(app2, peek=True))["keyOriginLoads"] for case in cases}
    print(f"                all COOL & disarmed; baseline loads={cool_loads}; waiting 12s (> hardTtl 8s + softTtl 3s)...")
    time.sleep(12)
    for case in cases:
        p2 = request_json(case.url(app2, peek=True))
        if p2["keyOriginLoads"] != cool_loads[case.name]:
            raise AssertionError(
                f"{case.name} kept refreshing after COOL: {cool_loads[case.name]} -> {p2['keyOriginLoads']}"
            )
        if p2["resident"]:
            raise AssertionError(f"{case.name} stayed resident past hardTtl after COOL: {p2}")
        print(f"                {case.name}: post-COOL OK (loads={p2['keyOriginLoads']}, resident=False)")


def main() -> int:
    app1 = sys.argv[1] if len(sys.argv) > 1 else APP_1
    app2 = sys.argv[2] if len(sys.argv) > 2 else APP_2
    run_id = str(int(time.time()))

    print("[0/3] Waiting for app-1 and app-2 health plus 2 connected Workers...")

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

    cases = [
        CompositeCase(
            name="catalog-template",
            path="/catalog",
            peek_path="/catalog/peek",
            params={"categoryId": run_id, "page": "2"},
            expected_key=f"catalog:{run_id}:2",
        ),
        CompositeCase(
            name="tenant-meet-in-middle",
            path="/tenants",
            peek_path="/tenants/peek",
            params={"tenantId": "org:acme", "region": "EU", "itemId": run_id},
            expected_key=f"tenants:org:acme:EU:{run_id}",
        ),
        CompositeCase(
            name="order-key-decoder",
            path="/orders",
            peek_path="/orders/peek",
            params={"tenant": "org:acme", "orderId": f"ord-{run_id}"},
            expected_key=f"orders:org:acme:ord-{run_id}",
        ),
    ]

    verify_composite_cases(app1, app2, cases)
    verify_items_lifecycle(app1, app2, f"hot-{run_id}")
    print("PASS: composite (template, Meet-in-the-Middle, KeyDecoder) and items lifecycles verified end-to-end")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        raise SystemExit(1)
