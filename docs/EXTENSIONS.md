[← Home](../README.md) · [中文](EXTENSIONS.zh.md) · [← API](API.md) · [Config](CONFIG.md) · [Monitor](MONITOR.md) · [Deploy](DEPLOY.md)

# Zeta Extension Points & SPI Guide

Extension points for observing heat leases and sync outcomes, replacing default heat/sync strategies, customizing the L1 Caffeine table, plugging in custom Worker service discovery, and writing deterministic application tests. For core read/write verbs, loaders, pattern policies, and annotations, see [API & Annotations Guide](API.md).

## 1. Extension Point Overview

| Extension Point                         | Bean Cardinality & Order                  | Execution Thread                                                                        | Typical Use Case                                                                                                                           |
| --------------------------------------- | ----------------------------------------- | --------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `HeatListener`                          | Multi-bean (`@Order`)                     | Ordered decision dispatcher; passive ends on Caffeine maintenance executor              | Metrics, audit trails, business heat state tracking                                                                                        |
| `SyncListener`                          | Multi-bean (`@Order`)                     | Ordered dispatcher (non-load hooks); `zetaPeerRefreshExecutor` (peer `REFRESH` results) | Sync latency/degradation auditing and alerting                                                                                             |
| `ZetaErrorListener`                     | Multi-bean (`@Order`)                     | Failing task's thread (defaults to `WARN` log if no bean registered)                    | Routing uncaught executor/scheduler/refresher exceptions to metrics or telemetry                                                           |
| `HeatPolicy`                            | Single bean (`@ConditionalOnMissingBean`) | Ordered per-key decision dispatcher                                                     | Custom prewarm, immediate `renew()`, and keep-warm gating on `HOT` / `COOL`                                                                |
| `SyncPolicy`                            | Single bean (`@ConditionalOnMissingBean`) | Ordered dispatcher (`admit`); `zetaPeerRefreshExecutor` (`settle`)                      | Filtering, downgrading, or masking peer `REFRESH` / `INVALIDATE` / clear events                                                            |
| `ZetaCacheCustomizer`                   | Multi-bean (`@Order`)                     | Context startup (before `zeta.cache.max-size` fallback)                                 | Weight-based eviction (`maximumWeight`), removal listeners, custom ticker/pool                                                             |
| `WorkerDiscovery`                       | Single bean (`@ConditionalOnMissingBean`) | Transport scheduler / push callback thread                                              | Native Nacos, Consul, or Kubernetes EndpointSlice discovery without Spring Cloud                                                           |
| `KeyDecoder`                            | Optional bean (or concrete no-arg ctor)   | Background warm / reload thread                                                         | Custom reverse decoding for multi-parameter `@ZetaCached` / `KeyPolicyRegistry` templates (see [API §5](API.md#5-declarative-annotations)) |
| `ZetaTestClock` / `ZetaWorkerContainer` | Test helper (not Spring beans)            | Caller test thread                                                                      | Deterministic virtual-time unit tests & Testcontainers Worker integration tests                                                            |

---

## 2. Event Listeners (`HeatListener`, `SyncListener`, `ZetaErrorListener`)

Register any number of listener `@Bean`s (ordered with `@Order`). Individual listener exceptions are caught and isolated so remaining listeners and ordered dispatchers keep running.

```java
@Configuration
public class ZetaObserverConfiguration {

  @Bean
  HeatListener heatLifecycleMonitor(MeterRegistry meters) {
    ConcurrentHashMap<String, DecisionStamp> active = new ConcurrentHashMap<>();
    return new HeatListener() {
      @Override
      public void onHot(HotEvent event) {
        active.put(event.key(), event.stamp());
        if (event.newlyHot() && !event.fromSnapshot() && event.inPrefix("flash:")) {
          meters.counter("flash.hot.promotions").increment();
        }
      }

      @Override
      public void onCool(CoolEvent event) {
        // Match by stamp so an asynchronous passive end never removes a newer lease
        active.remove(event.key(), event.stamp());
      }
    };
  }

  @Bean
  SyncListener syncAuditHook(MeterRegistry meters) {
    return new SyncListener() {
      @Override
      public void afterRefreshDegraded(SyncEvent event, DegradeReason reason, DegradeEffect effect) {
        meters.counter("zeta.app.sync.degraded", "reason", reason.name(), "effect", effect.name()).increment();
      }
    };
  }

  @Bean
  ZetaErrorListener backgroundErrorHook(MeterRegistry meters) {
    return (context, error) ->
      meters.counter("zeta.task.errors", "context", context, "type", error.getClass().getSimpleName()).increment();
  }
}
```

### Callback Trigger Quick Reference

| Interface           | Callback Method                               | Trigger Condition, Payload & Enum Values                                                                                                                                                                                                             |
| ------------------- | --------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HeatListener`      | `onHot(HotEvent)`                             | Valid `HOT` lease granted (`lease()`, `key()`, `stamp()`, `newlyHot()`, `fromSnapshot()`, `inPrefix()`, `stripPrefix()`; `newlyHot()` is `false` on lease renewals or live continuations).                                                           |
| `HeatListener`      | `onCool(CoolEvent)`                           | Live `HOT` lease ended (`lease()`, `key()`, `stamp()`, `reason()`, `fromSnapshot()`, `inPrefix()`, `stripPrefix()`; `HeatLease.EndReason`: `COOL`, `INCARNATION_DEAD`, `EVICTED`). Tombstone-only `COOL`s do not invoke this hook.                   |
| `HeatListener`      | `onSkipped(WorkerDecision, SkipReason)`       | `HOT` / `COOL` rejected before applying (`SkipReason`: `VERSION_STALE`, `GHOST_COOL` on `COOL` only, `SUPERSEDED`, `INCARNATION_DEAD`). `WorkerDecision` exposes `key()`, `stamp()`, `kind()`, `isHot()`, `isCool()`, `inPrefix()`, `stripPrefix()`. |
| `SyncListener`      | `afterRefresh(SyncEvent, EntryView)`          | Peer `REFRESH` reloaded successfully and wrote to L1.                                                                                                                                                                                                |
| `SyncListener`      | `afterRefreshDegraded(event, reason, effect)` | Peer `REFRESH` degraded to local invalidation (`DegradeReason`: `NO_LOADER`, `EMPTY`, `DECLINED`, `POLICY_INVALIDATED`, `NOT_PREWARMABLE`, `SATURATED`, `BREAKER_OPEN`, `TIMEOUT`, `FAILED`; `DegradeEffect`: `REMOVED`, `SOFT_EXPIRED`).            |
| `SyncListener`      | `afterInvalidate(SyncEvent)`                  | Peer `INVALIDATE` applied locally.                                                                                                                                                                                                                   |
| `SyncListener`      | `afterClear(List<SyncEvent>, int)`            | Merged clear batch sweep finished (receives effective clear events and affected entry count).                                                                                                                                                        |
| `SyncListener`      | `onSkipped(SyncEvent, SkipReason)`            | Sync event produced no L1 effect (`SkipReason`: `VERSION_STALE`, `INVALIDATION_TOMBSTONE`, `SUPERSEDED`, `POLICY_REJECTED`, `POLICY_FAILED`).                                                                                                        |
| `ZetaErrorListener` | `onError(String context, Throwable error)`    | Uncaught failure in a Zeta executor, scheduler, ordered dispatcher, or background refresher (multi-bean `@Order` fan-out; throwing listeners log `ERROR` with original failure attached as suppressed).                                              |

**Gotchas**:

- **Passive `HeatListener.onCool` can reorder**: Decision-driven callbacks execute in applied order per key (a replaced dead lease's `onCool` runs before the new `onHot`), whereas passive ends (`EVICTED` or lazy `INCARNATION_DEAD`) run asynchronously on Caffeine's maintenance executor. Always compare `event.stamp()` before deleting listener state, and never block in that callback.
- **Reconnect double-counting**: Check `event.fromSnapshot()` on both `HotEvent` and `CoolEvent` to distinguish connect-time `HotSnapshot` reconciliation from live transitions.
- **At-most-once Worker broadcasts**: Lost `COOL` messages are not replayed; attach independent timeouts to safety-critical business state.
- **Peer `REFRESH` threads**: For peer `REFRESH`, `afterRefresh`, `afterRefreshDegraded`, and post-load `onSkipped` run on `zetaPeerRefreshExecutor` (rejection fallback fires none); non-load hooks run on the ordered dispatcher.
- **`ZetaErrorListener`**: Must be fast, thread-safe, non-blocking, and must not throw.
- **`SubscriptionMode.AUTO` interaction**: When `zeta.cluster.subscriptions` and `KeyPolicyRegistry.subscribe(...)` are both empty, registering any `HeatListener`, `SyncListener`, non-default `HeatPolicy` (anything other than `HeatPolicy.DEFAULT` / `HeatPolicy.defaults()`), or non-default `SyncPolicy` (`SyncPolicy.defaults()`) starts the App in `WILDCARD` (`"*"`) subscription mode so callbacks never miss keys silently. Declaring explicit subscriptions opts custom listeners and policies into narrow prefix-targeted push.

See [design: heat plane](design/heat-and-counting.md#heat-plane), [peer refresh isolation and error handling](design/sync-and-versioning.md#peer-refresh-isolation-and-error-handling), and [failure behaviour](design/api-and-runtime.md#failure-behaviour).

---

## 3. Custom Heat Actions (`HeatPolicy`)

Expose one `@Bean HeatPolicy` to replace the default heat action (`@ConditionalOnMissingBean`; `HeatPolicy.DEFAULT` / `HeatPolicy.defaults()` is the default singleton sentinel recognized by `SubscriptionMode.AUTO`). The framework still enforces lease ordering, epoch/version guards, and listener fan-out; your policy receives sealed `HotContext` / `CoolContext` handles sharing read-only `HeatContext` queries (`key()`, `decision()`, `fromSnapshot()`, `inPrefix()`, `stripPrefix()`, `entry()`, `hasLiveEntry()`, `isLocalHot()`, `isClusterHot()`, `isHot()`, `isKeepWarmArmed()`, `policy()`).

```java
@Bean
HeatPolicy customHeatPolicy(FlashSaleLoader flashSaleLoader) {
  return new HeatPolicy() {
    @Override
    public void onHot(HotContext context) {
      if (!context.newlyHot()) {
        return; // ignore repeat broadcasts over an already-live lease
      }
      EntryView entry = context.entry();
      if (entry != null && entry.isLive()) {
        Duration remaining = entry.remainingHard();
        if (entry.isSoftExpired() || (remaining != null && remaining.toMillis() < 3_000L)) {
          context.renew();
        }
        context.armKeepWarm();
        return;
      }
      if (context.fromSnapshot()) {
        return; // avoid cold-loading the whole hot set on reconnect
      }
      if (context.stripPrefix("flash:") != null) {
        context.prewarm(() -> flashSaleLoader.load(context.key()));
        return;
      }
      context
        .prewarmAndArmKeepWarm()
        .thenAccept((res) ->
          log.debug("key={} outcome={} armed={}", context.key(), res.outcome(), res.keepWarmArmed())
        );
    }

    @Override
    public void onCool(CoolContext context) {
      context.cancelKeepWarmIfCold();
      HeatLease ended = context.endedLease();
      if (ended != null) {
        auditCool(context.key(), ended.age(), context.endReason());
      }
    }
  };
}
```

**Gotchas**:

- Never perform blocking I/O on `onHot` / `onCool` — they run on the per-key ordered decision dispatcher. `prewarm(...)` / `renew(...)` / `prewarmAndArmKeepWarm()` return async `CompletionStage`s whose callbacks run on the load thread (`armKeepWarm()` is safe from any thread).
- Default `HeatPolicy` keeps `prewarm()` and `armKeepWarm()` separate so cold prewarms never spend renewal budget until read; `prewarmAndArmKeepWarm()` checks residency first so `prewarm = OFF, keepWarm = ANY` still arms live residents.
- `onCool` runs even for tombstone-only `COOL`s where this node held no lease — check `context.endedLease() != null` before decrementing active state. `replacedLease()` on `HotContext` is non-null only when taking over a dead-incarnation lease.
- Contexts carry no write handle and never rewrite TTLs or record accesses.

See [CONTEXT.md — HeatContext / HeatLease](../CONTEXT.md#data-plane) and [design: heat plane](design/heat-and-counting.md#heat-plane).

---

## 4. Custom Sync Admission & Settlement (`SyncPolicy`)

Expose one `@Bean SyncPolicy` to replace the pass-through default (`@ConditionalOnMissingBean`). `admit(Context)` runs before loading a peer `REFRESH` (or applying an invalidation/clear); `settle(Context, Object)` runs after a peer `REFRESH` reload completes. `Context` exposes `event()`, `key()`, `affectsPrefix()`, `stripPrefix()`, `entry()`, `hasLiveEntry()`, `isLocalHot()`, `isClusterHot()`, `isHot()`, `isKeepWarmArmed()`, and `policy()` (`null` for `INVALIDATE_ALL`).

```java
@Bean
SyncPolicy customSyncPolicy() {
  return new SyncPolicy() {
    @Override
    public Admission admit(Context context) {
      SyncEvent event = context.event();
      if (event.isClear()) {
        return event.affectsPrefix("users:") ? Admission.PROCEED : Admission.SKIP;
      }
      if (event.isRefresh() && event.affectsPrefix("orders:")) {
        return Admission.INVALIDATE; // drop locally instead of reloading across nodes
      }
      return event.affectsPrefix("users:") ? Admission.PROCEED : Admission.SKIP;
    }

    @Override
    public ValueAction settle(Context context, Object resolvedValue) {
      if (resolvedValue instanceof User user) {
        if (user.deletedAt() != null) {
          return ValueAction.INVALIDATE;
        }
        if (!user.isComplete() && context.hasLiveEntry()) {
          return ValueAction.SKIP;
        }
        return ValueAction.apply(user.masked());
      }
      return ValueAction.apply(resolvedValue);
    }
  };
}
```

### `SyncPolicy.Admission` Semantics

| Admission    | `REFRESH`                                                | `INVALIDATE`                               | `INVALIDATE_ALL` / `INVALIDATE_PREFIX`             |
| ------------ | -------------------------------------------------------- | ------------------------------------------ | -------------------------------------------------- |
| `PROCEED`    | Triggers origin reload, then calls `settle`              | Evicts local entry by version              | Records watermark and joins merged sweep           |
| `INVALIDATE` | Skips reload; invalidates locally (`POLICY_INVALIDATED`) | Same as `PROCEED`                          | Same as `PROCEED`                                  |
| `SKIP`       | Leaves entry untouched (`POLICY_REJECTED`)               | Leaves entry untouched (`POLICY_REJECTED`) | Excludes this clear from sweep (`POLICY_REJECTED`) |

### `SyncPolicy.ValueAction` Semantics

| ValueAction              | Behavior                                                                                                    |
| ------------------------ | ----------------------------------------------------------------------------------------------------------- |
| `ValueAction.apply(val)` | Writes at the event version after re-checking version, tombstones, and `isCacheable`; degrades if rejected. |
| `ValueAction.INVALIDATE` | Discards reloaded value and invalidates locally by version (`POLICY_INVALIDATED`).                          |
| `ValueAction.SKIP`       | Leaves the resident local entry unchanged (`POLICY_REJECTED`).                                              |

**Gotchas**:

- For clear events (`INVALIDATE_ALL` / `INVALIDATE_PREFIX`), `context.entry()` is always `null`; use `event.affectsPrefix(...)` to test overlap safely across single-key, prefix, and table-wide clears.
- Returning `null` or throwing from `admit` / `settle` logs the failure and reports `SyncListener.SkipReason.POLICY_FAILED` without crashing the dispatcher.
- `EntryView.value()` is advisory and shared — never mutate it in place.

See [design: sync policy API and event model](design/sync-and-versioning.md#sync-policy-api-and-event-model) and [wire types, priority and clear semantics](design/sync-and-versioning.md#wire-types-priority-and-clear-semantics).

---

## 5. Customizing L1 Caffeine (`ZetaCacheCustomizer` & `ZetaCacheBuilder`)

Register one or more `@Bean ZetaCacheCustomizer`s (run in `@Order` sequence before Zeta applies the `zeta.cache.max-size` fallback) to attach orthogonal Caffeine hooks without exposing internal entry types:

- `maximumWeight(long, ToIntBiFunction<String, Object>)` — weight-based eviction overriding `zeta.cache.max-size` (maximum total weight `>= 1`; negative returned weight throws `IllegalArgumentException`).
- `removalListener(RemovalListener<String, EntryView>)` / `evictionListener(RemovalListener<String, EntryView>)` — receive immutable `EntryView` snapshots.
- `scheduler(Scheduler)`, `executor(Executor)`, `ticker(Ticker)`.

```java
@Bean
ZetaCacheCustomizer weightedCacheCustomizer() {
  return (builder) ->
    builder
      .maximumWeight(64L * 1024 * 1024, (key, value) -> value instanceof byte[] bytes ? bytes.length : 1024)
      .evictionListener((key, entry, cause) -> log.debug("evicted key={} cause={}", key, cause));
}
```

**Gotchas**:

- Call `maximumWeight(...)` at most once across all customizers (a second call throws `IllegalStateException`).
- When weighted sizing is active, Micrometer binds `zeta.cache.weight` and App `/actuator/zeta` adds `local.weightedSize` and `local.maximumWeight` (see [MONITOR §2](MONITOR.md#2-app-diagnostics-actuatorzeta) and [§4.1](MONITOR.md#41-app-metrics)).
- `recordStats()` and variable expiry are wired by Zeta and cannot be replaced.

See [CONFIG §3](CONFIG.md#3-l1-cache-ttl-and-background-warming) and [design: cache table](design/cache-engine.md#cache-table).

---

## 6. Custom Worker Service Discovery (`WorkerDiscovery` SPI)

For registries outside Spring Cloud `DiscoveryClient` (native Nacos SDK, Consul client, Kubernetes EndpointSlice watches), register a `@Bean WorkerDiscovery` (zero external dependencies in `zeta`). Registering it auto-activates cluster mode and gRPC transport without setting `zeta.workers` (unless `zeta.cluster.enabled=false` or `zeta.worker.enabled=true`).

```java
@Bean
WorkerDiscovery customWorkerDiscovery(RegistryClient client) {
  return new WorkerDiscovery() {
    @Override
    public List<WorkerEndpoint> resolve() {
      try {
        return client
          .healthyWorkers()
          .stream()
          .map((w) -> new WorkerEndpoint(w.host(), w.grpcPort()))
          .toList();
      } catch (Exception e) {
        return List.of(); // empty list keeps live streams open during transient outages
      }
    }

    @Override
    public boolean isDynamic() {
      return true; // return false for static lists to skip periodic polling
    }

    @Override
    public AutoCloseable subscribe(Runnable onChange) {
      return client.watch("zeta-worker", onChange); // closed automatically on shutdown
    }
  };
}
```

**Gotchas**:

- `resolve()` must be cheap and non-blocking; return `List.of()` on lookup failure instead of throwing (an empty list never closes active streams).
- `WorkerEndpoint(host, port)` trims `host` and validates non-blank host plus port in `[1, 65535]`.
- **Pool group filtering (`zeta.group`)**: Keep `WorkerEndpoint(host, port)` clean (one App talks to one Worker pool per `Zeta` instance). `DiscoveryClientWorkerDiscovery` filters instances via `?group=<name>&group-meta=zeta.group` (when expected group is `"default"`, missing/blank `group-meta` and `"default"` match; non-default groups require exact match). Custom `WorkerDiscovery` implementations should return only Workers belonging to the App's `zeta.group`; Workers also enforce `x-zeta-group-bin` fail-closed at `startCall` (`PERMISSION_DENIED` on mismatch).
- Apps must connect directly to **every** live Worker instance (`N×M` mesh) — never place Workers behind a single L4/L7 VIP, which splits a key's counts across separate sliding windows.

For full Nacos / Consul / Eureka setup, Spring Cloud `discovery://`, and custom Worker packaging, see [DEPLOY §4](DEPLOY.md#4-service-registry-integration-nacos--consul--eureka-and-custom-worker-packaging) and [design: discovery, reconnects and wire bounds](design/transport-and-reporting.md#discovery-reconnects-and-wire-bounds).

---

## 7. Application Testing Utilities (`ZetaTestClock` & `ZetaWorkerContainer`)

- **`ZetaTestClock`** (`io.github.hyshmily.zeta.ZetaTestClock`, in `zeta`): Deterministic `AutoCloseable` clock + Caffeine `Ticker` for application tests without sleeping. Always use try-with-resources so `close()` restores live time.
- **`ZetaWorkerContainer`** (`io.github.hyshmily.zeta.transport.grpc.testing.ZetaWorkerContainer`, optional Testcontainers support in `zeta-transport-grpc`): Launches `ghcr.io/hyshmily/zeta-worker:2.0.0`, exposes ports `9090` / `8080`, and waits for `/actuator/health/readiness` HTTP `200`.

```java
// 1. Deterministic TTL & expiry test (no Thread.sleep)
// Wire ZetaTestClock as a bean before Caffeine builds the L1 table; Spring closes AutoCloseable beans on shutdown
@TestConfiguration
static class TestClockConfig {

  @Bean(destroyMethod = "close")
  ZetaTestClock zetaTestClock() {
    return ZetaTestClock.fixed();
  }

  @Bean
  ZetaCacheCustomizer testClockCustomizer(ZetaTestClock clock) {
    return clock.customizer();
  }
}

// Inside the test (with @Autowired Zeta zeta and ZetaTestClock clock; standalone tests can use try-with-resources):
zeta.put("items:1", "v1", PutPolicy.hardTtl(Duration.ofSeconds(30)));

clock.advance(Duration.ofSeconds(31));

assertThat(zeta.getIfPresent("items:1")).isNull();

// 2. Real Worker container via Testcontainers (JUnit 5)
try (
  ZetaWorkerContainer worker = new ZetaWorkerContainer()
    .withAppName("order-service")
    .withGroup("orders")
    .withAuthToken("test-token")
    .withRulesFile(Path.of("src/test/resources/worker-rules.yml"))
) {
  worker.start();
  String endpoint = worker.workerEndpoint(); // host:mapped9090
  String mgmtUrl = worker.managementBaseUrl(); // http://host:mapped8080
}
```

For Zeta's own 5-tier test annotations, `testing/testkit` helpers (`VirtualClock`, `RaceGate`, `RecordingExecutor`, `Await`), and CI verification profiles, see [Testing Guide](TESTING.md).
