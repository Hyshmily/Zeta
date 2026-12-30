[← Home](../README.md) · [中文](API.zh.md) · [Extensions](EXTENSIONS.md) · [Config](CONFIG.md) · [Monitor](MONITOR.md) · [Deploy](DEPLOY.md)

# Zeta API & Annotations Guide

Complete usage guide for the programmatic `Zeta` facade, policy options, data loaders, pattern warming configuration, and declarative annotations (`@ZetaCached`, `@ZetaPut`, `@ZetaInvalidate`). For event listeners, replaceable heat/sync policies, Caffeine customization, and custom service discovery, see [Extensions & SPI Guide](EXTENSIONS.md).

## 1. Mental Model: Keys, TTLs, and Null Semantics

- **Flat business keys, zero envelopes**: Whatever `String` you write — `"users:42"`, `"app:v1:orders:9"`, `"home_banner"` — is stored verbatim, matched verbatim by `KeyPattern`, passed verbatim to `CacheLoader`, `SyncEvent`, and `HeatLease`, and evaluated verbatim by Worker rules. End prefix segments with a delimiter (`"users:"`, not `"users"`) so prefix clears and patterns do not sweep sibling families like `"users_audit:1"`. See [CONTEXT.md — Business Key](../CONTEXT.md#core-concepts) and [design: identity, boundaries and public types](design/api-and-runtime.md#identity-boundaries-and-public-types).
- **Single TTL ownership**: An entry's hard and soft lifetimes are decided only when it is created:
  - Explicit `put` / `@ZetaPut` declares them through `PutPolicy`.
  - Implicit fills (read-through miss, absent-key `refresh`, prewarm, cold peer `REFRESH`) use the declaring `@ZetaCached` static TTL (if any), else the key pattern's `Ttl` contract, else `zeta.cache.hard-ttl` with soft expiry disabled.
  - Reads accept **no TTL**, and heat never rewrites entry TTLs. See [design: TTL model](design/cache-engine.md#ttl-model).
- **TTL declaration vocabulary**: In annotation/policy millisecond declarations, `0` inherits the pattern/global default, `-1` disables soft expiry (rejected on `hardTtl`), and `Long.MAX_VALUE` (`"permanent"` on `hardTtl`) never expires. Finite packed TTLs cap at `2^31 - 1` seconds (`2147483647000` ms, ~68 years). Public `Duration` factories reject `< 1ms` (including `Duration.ZERO`) instead of silently treating sub-millisecond values as "inherit".
- **Nulls and validation**: `null` and `Optional.empty()` are never cached. Invalid keys (null/blank), negative TTLs (other than soft `-1`), non-positive tag counts, negative `localTopKeys(limit)`, invalid `KeyPattern`s, and `maximumWeight < 1` throw `IllegalArgumentException`; null required callbacks, values, collections, or `Class<V>` throw `NullPointerException`. Collection verbs validate **all-or-nothing** and collapse duplicate keys in first-seen order.

---

## 2. Programmatic Facade (`Zeta`)

Inject the `Zeta` bean (Spring bean name `zeta`; default implementation `DefaultZeta`). All methods are thread-safe. See [design: core verbs, warming and probes](design/api-and-runtime.md#core-verbs-warming-and-probes).

### Method Groups & Sub-Views

| Group                   | Methods                                                                                                                                                              | Key Semantics                                                                                                                                               |
| ----------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Reads (read-through)    | `get(key, loader/supplier/Class[, GetPolicy])`, `getAll(keys, batchLoader/Class[, GetPolicy])`                                                                       | Coalesces misses via `SingleFlight`; `Class<V>` forms use pattern loaders and throw `IllegalStateException` if missing or `ClassCastException` on mismatch. |
| Reads (cache-aside)     | `getIfPresent(key[, Class])`, `getAllPresent(keys[, Class])`                                                                                                         | Fresh-only L1 reads; counts hits/misses and feeds detection; never loads or refreshes.                                                                      |
| Probes (quiet)          | `peek(key[, Class])`, `peekEntry(key)`, `peekAll(keys[, Class])`, `peekAllEntries(keys)`                                                                             | No load, no refresh, no stats/detection side effects; hard-expired entries evicted, soft-expired returned as-is.                                            |
| Writes                  | `put(key, val[, PutPolicy])`, `putAll(entries[, PutPolicy])`                                                                                                         | Syncs value-less invalidation by default; defers to `afterCommit` in active transactions unless `immediate`.                                                |
| Invalidations           | `invalidate(key[, InvalidatePolicy])`, `invalidateAll(keys[, InvalidatePolicy])`, `invalidatePrefix(prefix[, InvalidatePolicy])`, `clearAll([InvalidatePolicy])`     | Default `Scope.BOTH` + transaction-deferred; clears use version watermarks against in-flight fills.                                                         |
| Refresh (value-only)    | `refresh(key, supplier/loader[, RefreshPolicy])`, `refresh(key[, RefreshPolicy])`, `refreshAll(map/keys+batchLoader/keys[, RefreshPolicy])`                          | Preserves a resident entry's declared hard/soft durations; local-only by default.                                                                           |
| Tagging (delegated)     | `tag(key[, count])`, `tagAll(map/keys)`                                                                                                                              | Delegates to `detector().tag*(..., TagMode.RECORD)`.                                                                                                        |
| Async (`zeta.async()`)  | `get`, `getAll`, `refresh` (each with and without policy)                                                                                                            | Non-blocking `CompletionStage` plane sharing `SingleFlight` with sync callers.                                                                              |
| Detector (`detector()`) | `tag`/`tagAll` (`TagMode`), `isClusterHealthy()`, `aliveWorkers()`, `isLocalHot(key)`, `isClusterHot(key)`, `isHot(key)`, `clusterLease(key)`, `localTopKeys(limit)` | Heat queries are read-only and never block on cluster I/O.                                                                                                  |
| Warming (`warm()`)      | `prewarm`/`prewarmAll`, `renew`/`renewAll`, `resolve(key)`, `resolvePattern(pattern)`, `defaultPolicy()`, `isEnabled()`, `isKeepWarmArmed(key)`                      | Async, local-only, records no access, reports `WarmOutcome` instead of throwing.                                                                            |
| Stats (`stats()`)       | `ZetaCacheStats(hitCount, missCount, evictionCount, estimatedSize)` + `requestCount()`, `hitRate()`, `missRate()`                                                    | Process-lifetime cumulative hit/miss/eviction counts plus live size estimate.                                                                               |
| Unsafe (`unsafe()`)     | `entries()`, `cleanUp()`, `forgetDedup(String...)`                                                                                                                   | Diagnostic snapshots (`EntryView`), manual Caffeine maintenance, and dedup cancellation.                                                                    |

### Reads, Cache-Aside, and Quiet Probes

```java
// Read-through (default GetPolicy: SOFT_REFRESH, report=true, callerRuns=false)
User user = zeta.get("users:42", () -> userRepo.findById(42L));

// Pattern-backed read (throws IllegalStateException when no loader is registered and L1 misses)
User loaded = zeta.get("users:42", User.class);

// Cache-aside request read: fresh L1 only; counts hit/miss and feeds detection
User cached = zeta.getIfPresent("users:42", User.class);

if (cached == null) {
  cached = userRepo.findById(42L);
  if (cached != null) {
    zeta.put("users:42", cached);
  }
}

// Quiet diagnostic probe: never loads, refreshes, counts, or reports
EntryView view = zeta.peekEntry("users:42");

if (EntryView.isLive(view) && view.isStale()) {
  log.debug("stale version={} remainingHard={}", view.dataVersion(), view.remainingHard());
}
```

> [!WARNING]
> Do not use `peek` / `peekEntry` on a request path — it feeds neither request stats nor hot-key detection, so a hot key read only through `peek` cools down while traffic stays high. Likewise, do not follow `getIfPresent() == null` with `get()` on the same request, or the miss is counted twice.

`EntryView` exposes `value()` (the entry's own reference — treat as read-only), `valueAs(Class<V>)`, `dataVersion()`, `isSoftExpired()`, `isHardExpired()`, `hasSoftTtl()`, `isLive()` (and null-safe static `EntryView.isLive(view)`), `isFresh()`, `isStale()`, `isPermanent()`, `remainingHard()`, and `remainingSoft()` (`null` when permanent / soft disabled). See [design: read path](design/cache-engine.md#read-path) and [expiry and refresh](design/cache-engine.md#expiry-and-refresh).

### Policy Options & Error Semantics

All policy classes are immutable and reuse singleton instances for common combinations; copy setters use `with*` (never `set*`). Passing `null` selects the verb's `defaults()`.

| Type               | Key Factories & Accessors                                                                                                                                                                                                                               | Defaults & Semantics                                                                                                                                                                                                                                              |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GetPolicy`        | `defaults()`, `revalidate()`, `returnStale()`, `noReport()`, `callerRuns()`, `withStalePolicy(StalePolicy)`, `withReport(boolean)`, `withCallerRunsLoader(boolean)`                                                                                     | `StalePolicy.SOFT_REFRESH`, `report = true`, `callerRuns = false`. Runs loaders on Zeta's load pool (timeout-interruptible) unless `callerRuns()` keeps them on the caller thread.                                                                                |
| `PutPolicy`        | `defaults()`, `localOnly()`, `immediate()`, `of(Ttl)`, `hardTtl(Duration)`, `permanent([Duration])`, `withTtl(Ttl)`, `withTtl(Duration, Duration)`, `withHardTtl`, `withPermanentHardTtl`, `withSoftTtl`, `disableSoftTtl`, `withSync`, `withImmediate` | `sync = true`, `immediate = false`, inherit pattern/global TTL. Broadcasts value-less `INVALIDATE` (or `INVALIDATE_BATCH` in `putAll`); `putAll` is **not atomic** across keys (stamp-chunk ordered per 4096 stamps; wire batches cap at 1000 entries / 128 KiB). |
| `InvalidatePolicy` | `defaults()`, `localOnly()`, `remoteOnly()`, `immediate()`, `immediate(Scope)`, `withScope(Scope)`, `withImmediate(boolean)`; `Scope`: `LOCAL`, `REMOTE`, `BOTH` (`remote()`)                                                                           | `Scope.BOTH`, `immediate = false`. Inside an active Spring transaction, removals (including `Scope.REMOTE`) defer to `afterCommit` unless `immediate = true`.                                                                                                     |
| `RefreshPolicy`    | `defaults()`, `synced()`, `immediate()`, `syncedImmediate()`, `withSync(boolean)`, `withImmediate(boolean)`                                                                                                                                             | `sync = false` (local-only), `immediate = false`. `synced()` broadcasts `REFRESH` after a successful reload; `null` or declined reloads leave the resident untouched.                                                                                             |
| `Ttl`              | `of(Duration)`, `of(Duration, @Nullable Duration)`, `permanent()`, `permanent(@Nullable Duration)`, `hardTtl()`, `softTtl()`, `hardTtlMs()`, `softTtlMs()`, `isPermanent()`, `hasSoftTtl()`                                                             | Resolved lifetime baseline. `Ttl.of(hard)` disables soft expiry (`PutPolicy.hardTtl(hard)` inherits soft instead).                                                                                                                                                |

**Suppression vs empty vs failure**: A loader returning `null` is an empty read (never cached). A load blocked by protection machinery falls back to a hard-valid stale entry when present, or throws `ZetaSuppressedException` (carrying `key()` and `reason()`: `BREAKER_OPEN`, `TIMEOUT`, or `SATURATED`). A failed loader exception similarly serves a hard-valid stale entry when present or rethrows the original cause — never `null`. See [design: write path](design/cache-engine.md#write-path), [invalidation](design/cache-engine.md#invalidation), and [options, SPIs and admission](design/api-and-runtime.md#options-spis-and-admission).

### Non-Blocking Async API (`zeta.async()`)

`Zeta.Async` returns `CompletionStage`s without blocking caller threads: fresh L1 hits complete immediately without a thread switch, soft-expired hits under `SOFT_REFRESH` complete immediately with the stale value while triggering a background refresh, and misses coalesce with both sync and async callers via `SingleFlight`.

```java
// Single-key async read-through
CompletionStage<User> userStage = zeta.async().get("users:42", () -> userClient.fetchAsync(42L), GetPolicy.defaults());

// Batch async read-through (invoked once per circuit-breaker shard for misses)
CompletionStage<Map<String, User>> usersStage = zeta
  .async()
  .getAll(List.of("users:1", "users:2"), (shardKeys) -> userClient.fetchBatchAsync(shardKeys));

// Value-only async refresh (preserves resident entry lifetimes)
CompletionStage<User> refreshed = zeta
  .async()
  .refresh("users:42", () -> userClient.fetchAsync(42L), RefreshPolicy.synced());
```

### Detection, Warming, Stats & Maintenance Views

- **`zeta.detector()`**: Use `TagMode.RECORD` (shared `WaveCounter`), `DETECT_ONLY` (direct local sketch), or `REPORT_ONLY` (direct Worker report) for keys stored outside L1. `isClusterHealthy()` / `aliveWorkers()` reflect `HealthView`; `isLocalHot`, `isClusterHot`, `isHot`, and `clusterLease(key)` inspect live heat without recording traffic; `localTopKeys(limit)` returns `List<TopKey>` (`(String key, long count)`).
- **`zeta.warm()`**: Proactive async warming/renewal returning `CompletionStage<WarmOutcome>` (or unmodifiable insertion-ordered `Map<String, WarmOutcome>` for `prewarmAll`/`renewAll`). Calling `prewarm(key)` ignores the pattern's `prewarm` trigger because the key was named explicitly, while still honoring `zeta.warm.enabled`, loader presence, and residency. `resolve(key)` / `resolvePattern(pattern)` / `defaultPolicy()` return loader-free `KeyPolicyView` (`matchedPattern`, `ttl`, `prewarm`, `keepWarm`, `hasLoader`, `hasBatchLoader`, `warmEnabled`, `prewarmSource`, `keepWarmSource` with `Source`: `YAML_OVERRIDE`, `PROGRAMMATIC`, `GLOBAL`).
- **`WarmOutcome`** (13 terminal outcomes, 6 exclusive `Category` values):
  - `APPLIED`: `STORED` (`isApplied() == true`, `isResident() == true`).
  - `NOOP`: `ALREADY_RESIDENT` (`isResident() == true`), `ABSENT_OR_EXPIRED`.
  - `REFUSED` (`isRefusedByPolicy() == true`): `DISABLED`, `NO_LOADER`, `TRIGGER_REJECTED`.
  - `UNAVAILABLE`: `SATURATED` (`isSuppressed()`), `BREAKER_OPEN` (`isSuppressed()`).
  - `SUPERSEDED`: `SUPERSEDED`.
  - `NOT_STORED`: `EMPTY`, `DECLINED`, `TIMEOUT` (`isSuppressed()` **and** `isFailure()`), `FAILED` (`isFailure()`).
    Use `outcome.category()` when tagging metrics so `TIMEOUT` is never double-counted.
- **`zeta.unsafe()`**: `entries()` returns read-only `EntryView` snapshots; `cleanUp()` runs pending Caffeine maintenance; `forgetDedup(keys...)` invalidates in-flight `SingleFlight` entries after out-of-band mutations.

---

## 3. Data Loaders (`CacheLoader` & `BatchCacheLoader`)

Both `io.github.hyshmily.zeta.CacheLoader<V>` and `io.github.hyshmily.zeta.BatchCacheLoader<V>` are `@FunctionalInterface`s, so plain lambdas, method references, and `Supplier`s work directly.

| Method                                                                     | When Invoked                                                                                                                                                                                                                           | Default                         |
| -------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------- |
| `CacheLoader.load(String)` / `BatchCacheLoader.loadBatch(Set<String>)`     | Foreground read misses (`loadBatch` receives one unmodifiable, non-empty key set per circuit-breaker shard).                                                                                                                           | Abstract                        |
| `CacheLoader.reload(String)` / `BatchCacheLoader.reloadBatch(Set<String>)` | Background soft refresh, keep-warm renewal, `refresh`/`refreshAll`, prewarm, and peer `REFRESH`. `refreshAll(keys, batchLoader)` calls `reloadBatch` once for the whole batch; `getAll`/`prewarmAll`/`renewAll` invoke once per shard. | Delegates to `load`/`loadBatch` |
| `isCacheable(String, V)`                                                   | Per-key L1 admission check before storing a non-`null` value obtained on the loader's behalf (`null` skips this method; explicit `put` never consults it).                                                                             | Returns `true`                  |

**Static factories** (named separately to avoid lambda overload ambiguity):

- `CacheLoader`: `admitting(load, BiPredicate)` / `admitting(load, Predicate)`, `reloading(load, reload)` / `reloading(load, reload, Predicate)` / `reloading(load, reload, BiPredicate)`, `supplying(Supplier)` / `supplying(Supplier, Predicate)`.
- `BatchCacheLoader`: `admitting(loadBatch, BiPredicate)` / `admitting(loadBatch, Predicate)`, `reloading(loadBatch, reloadBatch)` / `reloading(loadBatch, reloadBatch, Predicate)` / `reloading(loadBatch, reloadBatch, BiPredicate)`.

```java
// Separate foreground load (may use caller tx/security under callerRuns()) from stateless reload
CacheLoader<User> userLoader = CacheLoader.reloading(
  (key) -> userRepo.findByKeyInTx(key),
  (key) -> userReadOnlyRepo.findSnapshotByKey(key), // returning null skips replacement; keeps resident alive
  (key, user) -> user.isActive() && !user.isPlaceholder()
);

User user = zeta.get("users:42", userLoader, GetPolicy.defaults().callerRuns());

// Batch loader: misses group by circuit-breaker shard; absent or null map entries are misses
BatchCacheLoader<User> batchLoader = BatchCacheLoader.admitting(
  (keys) -> userRepo.findAllByKeys(keys),
  (key, user) -> user.isActive()
);

Map<String, User> users = zeta.getAll(List.of("users:1", "users:2", "orders:9"), batchLoader);
```

**Framework Behavior Across Loader Registration States**

| Framework Component                              | Loader Registered for the Key's Pattern (or `fallbackLoader` Matched)                                              | No Loader Registered                                                                                                                                       |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HeatPolicy` prewarm                             | Asynchronously loads missing values and arms keep-warm for resident entries; snapshots arm keep-warm only          | Skips prewarming; `HOT` still triggers `HeatListener` normally                                                                                             |
| `SyncReceiver` (peer `REFRESH`)                  | Asynchronously reloads from origin and updates L1 by version                                                       | Degrades to versioned local invalidation (`NO_LOADER` when a live resident exists or cold prewarm is eligible; `NOT_PREWARMABLE` when absent/non-warmable) |
| `SyncPolicy.settle` (peer `REFRESH` L1 decision) | Invoked after reload completes to transform, keep, or invalidate the result (re-checks `isCacheable` when applied) | Not invoked (already degraded to local invalidation)                                                                                                       |

**Gotchas**:

- `isCacheable` runs on whichever thread commits the value — keep it fast, pure, non-blocking, and thread-safe. A throwing predicate is treated as a refusal (`false`).
- Never re-enter `get` / `getAll` for the same key inside its own loader: same-thread self-re-entry fails fast with `IllegalStateException`.
- On `getAll` with `callerRuns()`, an active read-write transaction runs the batch isolated (no follower sharing, no L1 write).
- On `reload` / `reloadBatch`, returning `null` or omitting a key leaves the existing resident entry intact rather than turning a live entry into a miss.

See [design: read path](design/cache-engine.md#read-path), [reload guard and SingleFlight](design/cache-engine.md#reload-guard-and-singleflight-integration), and [options, SPIs and admission](design/api-and-runtime.md#options-spis-and-admission).

---

## 4. Pattern Policies & Background Warming (`ZetaKeyPolicyConfigurer`)

Declare per-pattern TTL baselines, background loaders, circuit-breaker shards, and prewarm/keep-warm triggers via one or more `@Bean ZetaKeyPolicyConfigurer`s (ordered by `@Order`), or bind invertible read methods with `@ZetaCached(pattern = ...)`. All declarations merge and freeze into an immutable snapshot at startup.

**Resolution precedence** (expanded once at freeze):

- Key matches: `EXACT` pattern > highest-precedence non-exact rule (`leadingLiteral.length()` desc → `TEMPLATE` before `PREFIX` → `totalLiteralLength` desc → `slotCount` desc → `canonical` asc) > global default.
- Dimension overrides: `zeta.warm.overrides` (triggers only) > programmatic registration (`ZetaKeyPolicyConfigurer` / `@ZetaCached(pattern = ...)`) > nearest parent prefix/template (`PREFIX` → `TEMPLATE` → `EXACT`) > global `zeta.*` default.

| Registration Method                                              | Input to Loader                           | Notes                                                                                                                                                                                                                                                           |
| ---------------------------------------------------------------- | ----------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `registry.pattern(pattern, r -> ...)`                            | —                                         | Exact key (`"home_banner"`), template (`"catalog:{0}:{1}"` / `"users:{id}:profile"`), or trailing-`*` prefix (`"users:*"`); `"users:{id}"` collapses to `"users:*"`. Blank, bare `"*"`, middle `"*"`, missing leading literal, and adjacent slots are rejected. |
| `r.loader(CacheLoader<?>)` / `r.loader(Supplier<?>)`             | Verbatim business key / none (`Supplier`) | Full key (`"users:42"`) with no decoding; `Supplier` ignores the key. Supported on `EXACT`, `PREFIX`, and `TEMPLATE`.                                                                                                                                           |
| `r.suffixLoader(CacheLoader<?>)`                                 | Prefix-stripped suffix (`"42"`)           | `PREFIX` patterns only; strips literal before `load`, `reload`, and `isCacheable`.                                                                                                                                                                              |
| `r.suffixLoader(parser, loader)`                                 | Parsed domain `<ID>`                      | `PREFIX` patterns only; malformed suffixes (parser returns `null` or throws) yield `null` without calling `loader`.                                                                                                                                             |
| `r.batchLoader(BatchCacheLoader<?>)`                             | Full business keys                        | Supported on `EXACT`, `PREFIX`, and `TEMPLATE`; adapts for single-key operations when no single-key loader is declared.                                                                                                                                         |
| `r.suffixBatchLoader(BatchCacheLoader<?>)`                       | Prefix-stripped suffixes                  | `PREFIX` patterns only; re-prefixes returned map keys back to full business keys.                                                                                                                                                                               |
| `r.suffixBatchLoader(parser, loader)`                            | `Set<ID>`                                 | `PREFIX` patterns only; skips malformed suffixes silently; skips calling `loader` if none parse.                                                                                                                                                                |
| `r.templateLoader(Class<A>, Function<A, ?>)`                     | Decoded slot `A`                          | 1-slot `TEMPLATE` (`"users:{id}:profile"`) or `PREFIX` (`"users:*"` / collapsed `"users:{id}"`); runs startup canonical-codec validation.                                                                                                                       |
| `r.templateLoader(Class<A>, Class<B>, BiFunction<A, B, ?>)`      | Decoded slots `(A, B)`                    | 2-slot `TEMPLATE`; runs startup Meet-in-the-Middle ambiguity proof and canonical round-trip check.                                                                                                                                                              |
| `r.templateLoader(List<Class<?>>, Function<Object[], ?>)`        | Decoded `Object[]` (non-null elements)    | Arbitrary-arity `TEMPLATE` or 1-slot `PREFIX`; runs the same startup ambiguity and canonical round-trip checks with no extra functional interface type.                                                                                                         |
| `r.decodedLoader(KeyDecoder, Function<@Nullable Object[], ?>)`   | Array returned by `KeyDecoder.decode`     | Arbitrary arity / custom splitting on `PREFIX` or `TEMPLATE` (for example multi-`String` keys).                                                                                                                                                                 |
| `r.ttl(Ttl)` / `r.ttl(hard[, soft])` / `r.ttlPermanent([soft])`  | —                                         | Declares **both** hard and soft TTL (`null` soft disables instead of inheriting).                                                                                                                                                                               |
| `r.hardTtl(Duration)` / `r.hardTtlPermanent()`                   | —                                         | Declares hard TTL only; soft window still inherits from parent prefix or default.                                                                                                                                                                               |
| `r.softTtl(Duration)` / `r.disableSoftTtl()`                     | —                                         | Declares/disables soft window only; hard TTL still inherits from parent prefix or default.                                                                                                                                                                      |
| `r.prewarm(trigger)` / `r.keepWarm(trigger)` / `r.warm(trigger)` | —                                         | `HeatTrigger`: `OFF` (default), `LOCAL`, `CLUSTER`, `ANY`.                                                                                                                                                                                                      |
| `r.disableWarm()`                                                | —                                         | Explicitly sets both triggers to `OFF` (vetoes inherited active triggers).                                                                                                                                                                                      |
| `registry.fallbackLoader(loader)` / `fallbackBatchLoader(batch)` | Verbatim business key(s)                  | Deployment-wide fallback for keys unmatched by any pattern; at most one of each.                                                                                                                                                                                |
| `registry.subscribe(String...)`                                  | —                                         | Declares explicit literal downlink subscription prefixes (e.g. `"orders:"`) or bare `"*"` for wildcard; embedded `'*'` (e.g. `"orders:*"`) is rejected. Opts custom listeners/policies into narrow push scope.                                                  |

```java
@Configuration
public class WarmConfiguration {

  @Bean
  ZetaKeyPolicyConfigurer warmConfig(
    UserRepository userRepo,
    OrderRepository orderRepo,
    BannerRepository bannerRepo,
    GenericSource fallbackSource
  ) {
    return (registry) -> {
      registry.pattern("users:*", (rule) ->
        rule
          .ttl(Duration.ofMinutes(5), Duration.ofMinutes(1))
          .prewarm(HeatTrigger.CLUSTER)
          .keepWarm(HeatTrigger.ANY)
          .loader(CacheLoader.admitting(userRepo::findByCacheKey, (k, u) -> u.isActive()))
      );

      // Narrower prefix overrides hard TTL and disables soft window; inherits loader and triggers
      registry.pattern("users:vip:*", (rule) -> rule.hardTtl(Duration.ofMinutes(30)).disableSoftTtl());

      // Typed suffix parser: malformed IDs return null without hitting the repository
      registry.pattern("orders:*", (rule) ->
        rule.suffixLoader(Long::valueOf, orderRepo::findById).warm(HeatTrigger.ANY)
      );

      // Composite flat-key template: startup-proven unambiguous decoding into (Long, Integer)
      registry.pattern("catalog:{0}:{1}", (rule) ->
        rule.templateLoader(Long.class, Integer.class, catalogRepo::findPage).warm(HeatTrigger.CLUSTER)
      );

      // Custom KeyDecoder escape hatch for multi-String keys
      registry.pattern("tenants:{tenant}:{slug}", (rule) ->
        rule.decodedLoader(tenantSlugDecoder, contentRepo::findByTenantAndSlug).warm(HeatTrigger.CLUSTER)
      );

      registry.pattern("home_banner", (rule) ->
        rule.ttlPermanent(Duration.ofSeconds(30)).loader(bannerRepo::loadCurrent).warm(HeatTrigger.CLUSTER)
      );

      // Dynamic multi-tenant fallback (batch fallback auto-adapts for single-key calls too)
      registry.fallbackBatchLoader(fallbackSource::loadBatch);

      // Optional explicit downlink push scope (literal prefixes or bare "*"; never "orders:*")
      registry.subscribe("users:", "orders:", "catalog:", "tenants:", "home_banner");
    };
  }
}
```

**Prefix-targeted downlink push (`SubscriptionMode`)**: In cluster mode, every App sends its `PrefixSubscription` on the `DOWNLINK` request (and additive updates on `UPLINK` when widening) so Workers push key-scoped `HOT`/`COOL` decisions, `HOT` snapshots, and sync frames only to matching sessions (plus `WILDCARD` sessions). Control the policy via `zeta.cluster.subscription-mode` (`AUTO` default, `STRICT`, `ALL`) and `zeta.cluster.subscriptions` (see [CONFIG §1](CONFIG.md#1-deployment-activation-and-tenant-identity)): `AUTO` narrows to declared/explicit prefixes when bounded and escalates durably to `"*"` on any uncovered key, prefix, write, invalidation, or `REPORT_ONLY`/tide access (starting as `"*"` when custom listeners/policies exist without explicit subscriptions, or whenever a fallback loader, an unbounded dynamic annotation, or no narrow prefixes exist; see [EXTENSIONS §2](EXTENSIONS.md#2-event-listeners-heatlistener-synclistener-zetaerrorlistener)); `STRICT` delivers only declared/explicit prefixes and warns once on uncovered keys or prefixes without escalating; `ALL` always subscribes `"*"`.

**Gotchas**:

- Standalone `@Bean CacheLoader<Object>` beans are **not** auto-detected — register loaders via `ZetaKeyPolicyConfigurer` or `@ZetaCached(pattern = ...)`.
- Registering a loader leaves `prewarm` and `keepWarm` at `OFF`. Setting `softTtl` never enables `keepWarm`.
- One owner per dimension: declaring two loaders or two conflicting TTL declarations for the same pattern fails startup. Calling `ttl(...)` together with `hardTtl(...)` / `softTtl(...)` on the same builder is also rejected.
- Any active trigger (`!= OFF`) without a resolvable loader fails startup, as does a `zeta.warm.overrides` entry matching no declared pattern or parent prefix.

See [design: key policy resolution and background warming](design/annotations-and-warming.md#key-policy-resolution-and-background-warming) and [CONFIG §3](CONFIG.md#3-l1-cache-ttl-and-background-warming).

---

## 5. Declarative Annotations

Auto-configured by `ZetaAnnotationAutoConfiguration` (no `@EnableCaching` required). One verb family per method: `@ZetaCached` alone, one or more `@ZetaPut`s (optionally paired with `@ZetaInvalidate`s), or one or more `@ZetaInvalidate`s alone.

| Annotation        | Target                          | Key Attributes                                                                                                                                                                                                                                            |
| ----------------- | ------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `@ZetaCached`     | Method, Annotation Type         | `key` (`""` when `pattern` supplies template/exact), `keyPrefix`, `pattern`, `decoder` (`KeyDecoder.None`), `condition`, `unless`, `hardTtl`, `softTtl`, `report` (`true`), `prewarm` (`INHERIT`), `keepWarm` (`INHERIT`), `stalePolicy` (`SOFT_REFRESH`) |
| `@ZetaPut`        | Method, Annotation (Repeatable) | `key` (required), `keyPrefix`, `condition`, `unless`, `hardTtl`, `softTtl`, `sync` (`true`), `immediate` (`false`)                                                                                                                                        |
| `@ZetaInvalidate` | Method, Annotation (Repeatable) | Exactly one of `key` / `keys` / `clearPrefix`; `keyPrefix`, `condition`, `beforeInvocation` (`false`), `immediate` (`false`), `scope` (`Scope.BOTH`)                                                                                                      |

### `@ZetaCached`

- **Four legal key/pattern shapes** (every other combination fails startup; no SpEL `pattern` auto-derivation):
  1. **Foreground-only**: `key` (+ optional `keyPrefix`), `pattern = ""`, `decoder = KeyDecoder.None.class`, `prewarm`/`keepWarm = INHERIT`.
  2. **Unified self-warming template/exact (recommended)**: `pattern` alone (`"home_banner"`, `"users:{id}"`, `"users:{id}:profile"`, `"catalog:{categoryId}:{page}"`, or positional `"catalog:{0}:{1}"`), `key = ""`, `keyPrefix = ""`, `decoder = KeyDecoder.None.class`. One declaration derives a zero-SpEL formatter, a proven Meet-in-the-Middle reverse decoder, and the routing `KeyPattern`.
  3. **Template forward + custom `KeyDecoder`**: `pattern = "orders:{tenant}:{orderId}"`, `key = ""`, `decoder = TenantOrderDecoder.class`. Keeps zero-SpEL formatting and template routing while `KeyDecoder` owns reverse splitting (e.g. multiple `String` slots).
  4. **SpEL forward + `KeyDecoder`**: `key = "'search:' + #req.tenant + '/' + #req.query"`, `pattern = "search:*"` (or anonymous template `"search:{}:{}"` / `"search:{0}:{1}"`), `decoder = SearchKeyDecoder.class`. Here `pattern` routes without binding method parameters.
- `key` is SpEL (`#p0`/`#a0`, discovered parameter names, `#root.methodName`/`args`/`target`/`targetClass`, `@beanName`, `T(...)`). `OpPlus` concatenation chains with at least one proven `String` operand on every `OpPlus` node and no `#result` or `#root` reference compile to the zero-SpEL formatter (`CompiledExpression.ConcatTemplate`). `keyPrefix` is literal text (supporting `${...}` placeholders, no SpEL; rejected when `key` is blank) prepended verbatim without turning `null` into the bare prefix.
- `hardTtl`, `softTtl`, `pattern`, and `keyPrefix` resolve `${...}` placeholders once at startup. TTLs accept durations (`"500ms"`, `"30s"`, `"5m"`, `"1h"`, `"7d"`, `"PT5M"`), keywords (`"permanent"` on `hardTtl`, `"off"` on `softTtl`), integer ms, or context-free SpEL evaluated once at startup (invocation-dependent TTL expressions are rejected on `@ZetaCached`).
- Supported return types: synchronous values, `Optional<T>` (unwrapped in L1; `Optional.empty()` is never stored), `CompletionStage`/`CompletableFuture`, and optional Reactor `Mono`. `void`/`Void`, raw `Future`, `Stream`, `Flux`, and other `Publisher`s fail startup. **Self-warming (`pattern`) methods do not support async return types (`CompletionStage`/`Mono`).**
- **Template reversibility & canonical identity**: Supported reversible scalars are `String`, the 8 primitives/wrappers, `BigInteger`, `BigDecimal`, `UUID` (fixed width 36), `LocalDate`, `LocalTime`, `LocalDateTime`, `Instant`, `Duration`, and non-empty enums with `toString().equals(name())`. Automatic templates require a non-blank leading literal, non-empty internal separators, no `*`, a bijection over `0..paramCount-1`, and a Meet-in-the-Middle anchor-character proof (fixed-width `UUID`/`char` step safely over any delimiter; at most one unbounded `String` (or one interior delimiter-overlapping slot where the left and right scans meet) may sit in any position; `LocalTime`/`LocalDateTime` cannot abut `:`). Forward formatting fails fast on `null`, containers, or blank values (allowing `' '` for `char`/`Character`); reverse decoding enforces canonical `String.valueOf(decoded).equals(slice)`. Single-slot `"users:{id}"` collapses to `PREFIX("users:*")`, and multi-slot parameter names canonicalize to `"catalog:{0}:{1}"` so renaming Java parameters never breaks YAML overrides.
- **`condition` & `KeyDecoder` on warmed methods**: Pure parameter-only `condition` (no `#root`, no `@bean`; avoid request-scoped `ThreadLocal` reads via `T(...)` because background loads have no caller) is allowed and evaluated against decoded `args[]` during background loads (returning `null` when `false`); `unless` allows only `#result` and `@bean`. `KeyDecoder` (`@FunctionalInterface`: `@Nullable Object @Nullable [] decode(String key)`) resolves in `AnnotatedWarmLoader.bindAll()` from a unique Spring bean or concrete non-inner class no-arg constructor (never during proxying). Returning `null` is a clean miss (`DEBUG` log); wrong arity, `null` primitive, or non-assignable element throws `IllegalStateException`.
- `prewarm`/`keepWarm` take `WarmTrigger` (`INHERIT` leaves ownership to configurer/YAML/global; `OFF` vetoes warming) and require an explicit `pattern` when not `INHERIT`.

```java
@Service
public class CatalogService {

  // Unified multi-parameter template: zero-SpEL formatting, automatic prewarm/keepWarm reversal,
  // and canonical YAML override key "catalog:{0}:{1}"
  @ZetaCached(
    pattern = "catalog:{categoryId}:{page}",
    hardTtl = "${app.cache.catalog-ttl:2m}",
    softTtl = "30s",
    prewarm = WarmTrigger.CLUSTER,
    keepWarm = WarmTrigger.ANY
  )
  public PageResult<Product> listProducts(Long categoryId, int page) {
    return productRepo.findByCategory(categoryId, page);
  }

  // Custom KeyDecoder escape hatch for two unbounded String slots
  @ZetaCached(
    pattern = "orders:{tenant}:{orderId}",
    decoder = TenantOrderDecoder.class,
    hardTtl = "5m",
    prewarm = WarmTrigger.CLUSTER
  )
  public Order findOrder(String tenant, String orderId) {
    return orderRepo.find(tenant, orderId);
  }

  @ZetaCached(
    key = "'orders:' + #orderId",
    condition = "#orderId != null && !#bypass",
    unless = "#result.status == 'PENDING'",
    softTtl = "10s",
    hardTtl = "1m"
  )
  public Order getOrder(String orderId, boolean bypass) {
    return orderRepo.findById(orderId);
  }

  @ZetaCached(pattern = "home_banner", prewarm = WarmTrigger.CLUSTER, keepWarm = WarmTrigger.ANY)
  public Banner getHomeBanner() {
    return bannerRepo.load();
  }
}
```

### `@ZetaPut`

Repeatable (`@ZetaPuts`) for updating a primary key and secondary indexes in declaration order. A `key` referencing `#result` is evaluated post-body; `#result`-free keys validate pre-body. TTL SpEL expressions may reference `#result` and always evaluate at write time (after return, once non-null and not vetoed by `unless`). Each `@ZetaPut.condition` gates **only its own write** — sibling `@ZetaPut`s and co-declared `@ZetaInvalidate`s still run independently.

```java
@Service
public class AccountWriteService {

  // keyPrefix is never prepended to null: when #result.id is null, the write is skipped;
  // unless vetoes non-null results; transient store/post-body invalidation errors route to
  // ZetaErrorListener (preserving return value)
  @ZetaPut(
    key = "#result.id",
    keyPrefix = "accounts:",
    unless = "#result.status != 'ACTIVE'",
    hardTtl = "#result.isVip() ? '1h' : '10m'",
    softTtl = "30s",
    sync = true
  )
  @ZetaInvalidate(clearPrefix = "'accounts:list:'")
  public Account createAccount(AccountDraft draft) {
    return accountRepo.insert(draft);
  }

  @ZetaPut(
    key = "#token",
    keyPrefix = "sessions:",
    condition = "#token != null",
    sync = false,
    hardTtl = "30m",
    softTtl = "off"
  )
  public Optional<UserSession> refreshLocalSession(String token) {
    return sessionClient.fetch(token);
  }
}
```

### `@ZetaInvalidate`

Repeatable (`@ZetaInvalidates`). Exactly one of `key`, `keys` (array/`Iterable`, **up to 1024 distinct elements** per call), or `clearPrefix` must be set. `keyPrefix` works with `key` or `keys` and is rejected with `clearPrefix`. `beforeInvocation = true` runs before the body, forbids `#result`, and implies `immediate = true`; setting `immediate = true` alone keeps post-body ordering while bypassing transaction `afterCommit` deferral.

```java
@Service
public class InventoryWriteService {

  @ZetaInvalidate(key = "#skuId", keyPrefix = "inventory:", beforeInvocation = true)
  public void deductStock(Long skuId, int quantity) {
    inventoryRepo.decrease(skuId, quantity);
  }

  @ZetaInvalidate(keys = "#skuIds", keyPrefix = "inventory:", condition = "#skuIds != null")
  public void deleteAll(List<Long> skuIds) {
    inventoryRepo.deleteAll(skuIds);
  }

  // Only a #result-referencing key in a post-body invalidation skips on null (via keyPrefix + safe nav);
  // a non-#result key resolving to null throws IllegalStateException whenever the removal runs
  @ZetaInvalidate(
    key = "#result?.configKey",
    keyPrefix = "config:",
    condition = "#result != null && #result.published",
    scope = InvalidatePolicy.Scope.REMOTE
  )
  public ConfigItem updateConfig(ConfigUpdateForm form) {
    return configRepo.update(form);
  }
}
```

### Composed Annotations (`@AliasFor`)

Meta-annotate any verb with Spring `@AliasFor` overrides to define domain-specific annotations:

```java
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@ZetaCached(hardTtl = "1h", softTtl = "off")
public @interface DictCached {
  @AliasFor(annotation = ZetaCached.class, attribute = "key")
  String key() default "'dict:' + #code";
}
```

### Common Pitfalls & Startup Validation

- **Detached reflective refresh**: Background soft-refresh and `@ZetaCached(pattern = ...)` loaders invoke the unwrapped target reflectively — outside transaction, method-security, and request-scoped advice (proxy-only fallbacks re-enter remaining advice with the cache read bypassed). Do not put `softTtl` or `pattern` on methods relying on caller-scoped advice; `#root`/`@bean` in `condition` and invocation-state `unless` are rejected with `pattern` (pure parameter-only `condition` is evaluated on decoded `args[]`).
- **Scalar & container keys**: `String` keys are used verbatim; other non-null scalars use `String.valueOf` (`42L` collides with `42`). Arrays, `Collection`s, and `Map`s fail with `IllegalStateException`.
- **`'prefix:' + #result?.prop` concatenates `"prefix:null"`**: The `'prefix:' + #arg` null-guard fast path applies only to `#result`- and `#root`-free concatenations and bare method-parameter slots. Use `keyPrefix = "prefix:", key = "#result?.prop"` so `null` stays `null` and is skipped cleanly.
- **`REVALIDATE` requires a soft window**: `@ZetaCached(stalePolicy = StalePolicy.REVALIDATE, softTtl = "off")` (or `"-1"`) fails startup.
- **Proxy rules & fail-fast scanning**: Self-invocation inside the same bean bypasses AOP proxies; `final` concrete methods without an interface cannot be intercepted by CGLIB. Plan resolution runs at proxy creation time (including JDK proxies), failing startup on malformed SpEL, unknown parameter names, duplicate conflicting verbs, or out-of-range TTLs.

See [design: verb model and refresh bypass](design/annotations-and-warming.md#verb-model-and-refresh-bypass), [key stringification and SpEL guards](design/annotations-and-warming.md#key-stringification-and-spel-guards), [annotation reads](design/annotations-and-warming.md#annotation-reads), and [annotation attributes](design/annotations-and-warming.md#annotation-attributes).
