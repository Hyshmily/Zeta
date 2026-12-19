# API Surface, Configuration & Runtime

[← Design Decisions Index](../design-decisions.md)

Public Java facade API, configuration surface, locking, executors, periodic scheduling, failure behaviour, metrics, and class layout (`common`).

## Contents

- [API surface](#api-surface)
- [Configuration surface](#configuration-surface)
- [Locking](#locking)
- [Executors](#executors)
- [Scheduling](#scheduling)
- [Failure behaviour](#failure-behaviour)
- [Metrics](#metrics)
- [Class layout](#class-layout)

## API surface

**Four data verbs, two quiet probes, one cache-only request read, one raw escape hatch.**

```java
V        get(key, loader|reader, GetPolicy)            // read-through; null = miss
Map<K,V> getAll(keys, batchLoader, GetPolicy)          // batch: one call per shard, admission + batched soft reload
V        lookup(key, report)                           // cache-only fresh request read; counts hit/miss, no load/refresh
Map<K,V> lookupAll(keys, report)                       // batch cache-only read; one clock sample, distinct valid keys
void     put(key, value, PutPolicy)                    // local by default; synced() = cluster invalidation
void     putAll(entries, PutPolicy)                    // batch write under one tx boundary + contiguous stamp block
void     invalidate(key, InvalidatePolicy)             // sync on by default
void     invalidateAll(keys, InvalidatePolicy)         // distinct valid keys batched per chunk
void     clearPrefix(prefix, InvalidatePolicy)         // scoped clear + INVALIDATE_PREFIX
void     clearAll(InvalidatePolicy)                    // one INVALIDATE_ALL; Scope.LOCAL = this JVM only
T        peek(key)                                     // L1 only, no load, no detection (also peek(key, Class<T>))
Map<K,T> peekAll(keys)                                 // batch quiet probe (also peekAll(keys, Class<T>))
EntryView peekEntry(key)                               // snapshot: value, dataVersion, remaining lifetimes, expiry flags
Map<String, EntryView> peekEntries(keys)               // batch snapshot probe
void     refresh(key, reader|loader, RefreshPolicy)    // value-only renewal; defaults() = local, deferred in tx
void     refresh(key, RefreshPolicy)                   // renewal through the pattern's registered loader
void     refreshAll(loaders, RefreshPolicy)            // heterogeneous per-key supplier fan-out
void     refreshAll(keys, batchLoader, RefreshPolicy)  // single batch reloadBatch call under one transaction
void     refreshAll(keys, RefreshPolicy)               // each key's own pattern loader
void     tag(key, count, TagMode) / tagAll(...)        // manual access tagging (RECORD, DETECT_ONLY, REPORT_ONLY)
boolean  isCacheAvailable()                            // false in Worker-only mode
ZetaCacheStats stats()                                 // request-level hit/miss + raw size/evictions
Zeta.Warm warm()                                       // async prewarm/prewarmAll, renew/renewAll (+ batch), policy & state
Zeta.Detector detector()                               // isLocalHot, isClusterHot, isHot, clusterLease, localTopKeys
Zeta.Unsafe unsafe()                                   // raw Caffeine table + forgetDedup
```

**Proactive async warming and renewal live together under `Zeta.warm()`, backed by `WarmGate`.**
Synchronous `refresh` blocks the caller, throws on error, supports peer sync, and recreates absent
keys; proactive async `prewarm`/`renew` never block, never pollute access counts, respect
`zeta.local.warm.enabled` and the shared background budget, and report every refusal/failure as a
`WarmOutcome`. Keeping top-level `Zeta.prewarm(String)` beside `Zeta.refresh(...)` while leaving
`renew` only on `HotKeyContext` and hiding `isKeepWarmArmed`/`isWarmEnabled` inside a separate
`Zeta.WarmPolicies` view forced callers to hunt across three surfaces and left facade callers
without non-blocking resident renewal (`renew`/`renewAll`) or batch startup warm-up (`prewarmAll`).
`Zeta.warm()` (`Zeta.Warm`) unifies all five `prewarm`/`renew` shapes (plus `prewarmAll`/`renewAll`
and policy/state inspection `resolve`, `resolvePattern`, `defaultPolicy`, `isEnabled`,
`isKeepWarmArmed`), and `WarmGate` owns the gate order for all five so `Zeta.Warm` and
`HotKeyContext` share one implementation without drift. Similarly, `Zeta.detector()` (`Zeta.Detector`)
uses `isLocalHot`/`isClusterHot`/`isHot`, matching `HotKeyContext`, `SyncPolicy.Context` and
`HeatView`, while `Zeta.unsafe()` (`Zeta.Unsafe`) drops the redundant `*Admin` suffix. Owner:
`Zeta.Warm`, `DefaultZeta.WarmView`, `WarmGate`, `HotKeyContextFactory`, `Zeta.Detector`,
`Zeta.Unsafe`.

**A batch renewal is one source call per shard, not one per key.** `Zeta.Warm.renewAll(Collection,
BatchCacheLoader)` reserves one hard-renewal ticket per resident key, spends one limiter permit per
circuit-breaker shard, issues one `reloadBatch` per shard and completes one future per key, so a
caller gets per-key outcomes with batch cost. Three rules keep it equivalent to the single-key
renewal: a key with no live resident answers `ABSENT_OR_EXPIRED` without being requested from the
source (a renewal replaces residents, it never resurrects an absent or invalidated key); a key whose
ticket is already in flight is upgraded and shares that load rather than paying a second source
call; and settlement stays per key, so one superseded or invalidated key cannot deny the rest of its
shard. The formerly kept `renewAll(Collection, CacheLoader)` overload was withdrawn: besides fanning
out N+1 `reload` calls and N background permits, `CacheLoader` (`load(String)`) and
`BatchCacheLoader` (`loadBatch(Set<String>)`) are both single-argument `@FunctionalInterface`s, so
having both overloads caused javac functional-interface overload ambiguity on implicit lambdas
(`zeta.warm().renewAll(keys, batch -> ...)`). Keeping `BatchCacheLoader` as the sole loader-accepting
`renewAll` overload removes that ambiguity and matches `getAll` / `prewarmAll` / `refreshAll`.
Owner: `Zeta.Warm.renewAll`, `DefaultZeta.WarmView`, `HotKeyCache.renewBatchAsync`,
`BackgroundRefresher.renewHardBatch`, `DefaultBackgroundRefresher.submitHardShard`.

**`prewarmAndArmKeepWarm` checks residency before it attempts a prewarm.** Composing the two
actions as "prewarm, then arm if it stored" is not equivalent to "make it resident, then arm": the
prewarm gates run _before_ its residency probe, so a pattern with `prewarm = OFF`
answered `TRIGGER_REJECTED` for a key that was already resident and whose
renewal was the entire point. `prewarm = OFF, keepWarm = ANY` is a supported declaration — do not
cold-warm, keep what is hot alive — and under the old composition a HOT handler's one-liner armed
nothing for those keys: the entry stopped being renewed, expired out of L1 while the cluster still
held it hot, and every read until the next decision paid the source. The resident branch now answers
`ALREADY_RESIDENT` and arms on the calling thread, which also makes the combinator's answer honest
about _why_ nothing was loaded. The outcome describes the key, not the warm plane: a resident key
answers `ALREADY_RESIDENT` even when the global switch is off, because the refused arming is
`armKeepWarm()`'s `false`, not a load outcome — a handler that must distinguish "warming is off"
calls `prewarm()` itself. The branch answers with the constant's cached stage, which is why
`WarmOutcome.stage()` is public: composing outcomes is a caller's job too, and the alternative
allocates a future per decision on exactly the path the constants exist to keep alloc-free. Owner:
`HotKeyContext.prewarmAndArmKeepWarm`, `HotKeyContextFactory.armKeepWarm`, `WarmOutcome.stage`.

**`refreshAll(keys, policy)` resolves every loader before submitting one task.** The batch form of
`refresh(key, policy)` — a message handler holds a list of keys and no loader. A missing pattern
loader is a wiring error, and half-submitting the fan-out would leave the caller unable to tell
which keys were refreshed, so the whole batch is resolved first and the call throws before any
submission. An _invalid_ key is still skipped rather than rejecting the batch: it has no entry to
renew, and a batch built from a query result legitimately contains no-key rows. Owner:
`DefaultZeta.refreshAll`.

**Type-safe `peek` and `peekAll` check value types at the quiet probe boundary.** `Zeta.peek(key,
Class<T>)` and `Zeta.peekAll(keys, Class<T>)` (alongside `EntryView.valueAs(Class<T>)`) filter
resident values with `type.isInstance(value)` before returning (`null` for `peek`, omitted for
`peekAll`). Because L1 is a single flat `Cache<String, CacheEntry>` shared across types, an unchecked
cast on untyped `peek` surfaces as a `ClassCastException` at downstream dereference when another
caller wrote a different type under the same key. Owner: `Zeta`, `DefaultZeta`, `HotKeyCache.peek`,
`HotKeyCache.peekAll`, `HotKeyCache.unwrapAs`, `EntryView.valueAs`.

**The explicit-duration prewarm overloads are withdrawn; prewarm uses the pattern contract.**
`Zeta.Warm.prewarm(key, loader, Duration)`, `prewarm(key, Supplier, Duration)`, `prewarmAll(keys,
loader, Duration)`, and the `HotKeyContext` explicit-lifetime `prewarm(loader, hardTtl[, softTtl])`
forms were removed so every warming entry point resolves the key's pattern `TtlContract` through
`WarmGate` (global defaults when no pattern declares one). Previously those overloads resolved the
caller's durations against the global defaults (`1`-arg inherited `zeta.local.soft-ttl-ms`; `2`-arg
`null` disabled the soft window), a second lifetime source beside the pattern contract that let one
key live differently depending on which path stored it. Owner: `Zeta.Warm`, `DefaultZeta.WarmView`,
`WarmGate`, `HotKeyContext`, `HotKeyContextFactory`, `KeyPolicyRegistry`.

**The policy context is the one shape both extension points see.** `SyncPolicy` decided on
`(SyncEvent, EntryView)` and nothing else: a custom policy could not tell a hot key from a cold one
and could not see the pattern's declaration. The workaround —
injecting `Zeta` — invites a Spring cycle (the sync plane is built before the facade) and hands a
decision layer the whole write surface. `SyncPolicy.Context` is the same answer `HotKeyContext`
gives a handler: event, snapshot, both heat sources and a loader-less
`KeyPolicyView`. The flat signatures were _replaced_, not kept beside the context: two ways to
implement one policy means an implementer can override the one the framework no longer calls, and
the decision silently becomes a no-op — the failure mode this codebase refuses everywhere else. The
view record `KeyPolicyView` is shared by both `SyncPolicy.Context` and `HotKeyContext` for the same
reason: two records with the same fields drift, and a fact added to one is a fact a custom policy
cannot see. For `INVALIDATE_PREFIX` events, `SyncPolicy.Context.isLocalHot()` and `isClusterHot()`
answer `false` (never probing HeavyKeeper or `HeatDirectory` with a prefix string), while `policy()`
still resolves the prefix pattern. Owner: `SyncPolicy`, `SyncPolicy.Context`,
`SyncContext.PolicyContext`, `KeyPolicyView`.

**`KeyPolicyView` is the only published policy record, and the facade resolves it.** `Zeta.Warm.resolve`,
`resolvePattern` and `defaultPolicy()` used to answer the resolved record, which carries the pattern's
`CacheLoader` — including the reflective loader `@ZetaCached(warmPattern = ...)` installs. A caller
holding it can invoke `loader.reload(key)` directly: on an ordered dispatcher that blocks every key
queued behind it, and in every case it bypasses SingleFlight, the shared background permit, the
circuit breaker, the timeout budget and the version stamp, so a value lands unguarded, unstamped and
unbroadcast — invisible to read dedup and unreachable by a peer's invalidation. The resolved record
therefore became the registry's own working type (`@Internal`) and the loader-free
`KeyPolicyView` is what `Zeta.Warm` answers and what both extension points already projected. The
projection lives in one place, `KeyPolicyRegistry.view(cacheKey)`, because it needs both halves —
the frozen policy and the live `zeta.local.warm.enabled` switch — and pairing them by hand at three
call sites is how the view and the gate drift apart. `Source` moved onto the view for the same
reason: a public record cannot name an internal enum in a component signature, and the trigger's
originating layer (`YAML_OVERRIDE` / `PROGRAMMATIC` / `GLOBAL`) is exactly what a custom policy
branches on. Owner: `KeyPolicyView`, `KeyPolicyView.Source`, `KeyPolicyRegistry.view`,
`Zeta.Warm`, `DefaultZeta.WarmView`, `ResolvedKeyPolicy`.

**A prewarm reports its own verdict, not the resident someone else left.** The leader commit records
the outcome it observed — `DECLINED`, `STORED` or `SUPERSEDED` — in one slot the caller owns
(`WarmOutcome[1]` for a single key, a per-key map for a batch), and that slot is what separates "this
call declined the value" from "a concurrent writer's value is resident"; a leader whose write the
version guard refused reports `SUPERSEDED` instead of the `STORED` a residency probe would infer. A
follower never runs the commit, so its slot stays empty and it infers from the resident — the only
thing it can observe. One enum constant per key replaced three `ConcurrentHashMap.newKeySet()`
collections on the batch path plus a `WarmCommit` instance rebuilt from three lookups per key: the
commit's verdict _is_ the caller's answer, so the intermediate vocabulary only re-encoded it.

**The shard is resolved once per key.** `warmBatchAsync` groups its cold keys by
`SingleFlight.shardOf`, which is a prefix-table scan, and the flight layer's batch entry point
grouped them again — deduplicating an already distinct list into a fresh `LinkedHashSet` and hashing
every key through the same table a second time. `loadShardAsync` takes the shard and its keys as the
caller resolved them, so a reconnect prewarm of a few thousand keys pays one grouping instead of
two. The grouping walk is one `CircuitBreakerRegistry.forEachShard` shared with the batch read and
the background refresh, so a change to the single-shard fast path cannot reach one batch path and
miss another. Owner: `HotKeyCache.warmOutcome`, `warmAsync`, `warmBatchAsync`,
`CircuitBreakerRegistry.forEachShard`, `SingleFlight.loadShardAsync`.

**Diagnostic probes are quiet at the Caffeine level.** `peek`, `peekEntry`, `peekAll` and
`peekEntries` read through `getIfPresentQuietly`: `getIfPresent` feeds the W-TinyLFU sketch, the
recency queue and the hit counter, so a dashboard polling `peekEntry` would keep cold keys alive and
skew the eviction policy it is inspecting — and `recordStats`-based tests would have counted those
probes as real hits. Owner: `HotKeyCache.residentEntry`.

**Named factories replace sentinels at the call site.** `Long.MAX_VALUE` for a permanent entry, `-1`
for a disabled soft window, and a chained pair of copy setters for "both lifetimes" are all
engine vocabulary that leaked into application code. `permanentHardTtl()`, `withTtl(hard, soft)`,
`ofTtl(...)`, `revalidate()`, `noReport()` and `synced(hard, soft)` state the intent once and keep
the encoding inside the record. `CacheLoader` gained `admitting(...)` and `reloading(...)` rather
than one overloaded `of(...)`: a single `of(load, second)` shape is ambiguous for an implicit
lambda — `v -> true` is assignable both to `Function<K, V>` and to `Predicate<V>` — so javac would
pick a seam for the caller. `EntryView` answers `isFresh`/`isStale`/`isPermanent` because composing
`hardExpired` with `softExpired` by hand is where a policy gets "fresh" wrong, and
`WarmOutcome.category()` exists because the boolean predicates overlap on `TIMEOUT` by design:
branching is the caller's question, a metric tag needs exactly one value. Owner: `GetPolicy`,
`PutPolicy`, `CacheLoader`, `EntryView`, `WarmOutcome`.

**No boolean parameter pairs.** `TagMode` replaced `(skipDetection, skipReport)`;
`InvalidatePolicy.Scope` replaced `(local, remote)` booleans; `RefreshPolicy` (`sync`,
`immediate`) replaced `refresh(..., boolean sync)` and matches `InvalidatePolicy`'s
transaction-timing control. Call sites read as intent. The `immediate(boolean sync)` shorthand was
deleted for the same reason: `immediate(Scope.BOTH)` says which scope and that the removal bypasses
the transaction deferral, where `immediate(true)` reads as "yes, immediate" and hides the scope it
also chose. Named factories avoid colliding with record component accessors (`sync()`, `immediate()`):
`PutPolicy.synced()`, `InvalidatePolicy.bothImmediate()`, and `RefreshPolicy.localImmediate()` /
`syncedImmediate()`.

**Options are closed per family.** `GetPolicy` carries only read knobs, `PutPolicy` only write
knobs, `InvalidatePolicy` only invalidation knobs, and `RefreshPolicy` only refresh knobs. A
mis-scoped knob is a compile error instead of a silent no-op. Each record is immutable:
`defaults()` and the semantic shorthands (`synced()`, `localOnly()`, `bothImmediate()`,
`localImmediate()`, `syncedImmediate()`) build one, and a copy setter (`withScope(...)`,
`withSync(...)`, `withImmediate(...)`, and friends) returns a new instance instead
of mutating the receiver, so a plan's prebuilt policy stays safe to share across calls and threads.
The `with` prefix is part of the contract, not a style choice: a `set`-named copy setter reads as an
in-place mutation, and a caller that discards its return value silently keeps the old lifetime. A
`null` options argument selects the verb's no-options default. `GetPolicy` carries no TTL at all
(reads declare no lifetime); `PutPolicy` accepts primitive `long` and `Duration` directly — writes
always store an entry and evaluate both TTLs, so wrapping write TTLs in `LongSupplier` would pay
per-write heap allocation and indirection for zero laziness gain. Owner: `GetPolicy`, `PutPolicy`,
`InvalidatePolicy`, `RefreshPolicy`.

**No second cache API.** The former builder/handle layer was deleted: it had one caller (its own
test), duplicated the options records, and offered runtime `Assert`s instead of type safety.
One-off configuration is a `GetPolicy` constant.

**`unsafe().raw()` is an escape hatch, not a peer API.** It exposes the live Caffeine table for
eviction introspection, bulk scans and diagnostics. A raw write skips version allocation,
broadcast, admission and the decision stamp; the caller owns every guarantee it skips. One of
those guarantees the caller cannot uphold alone: a raw removal cannot forget the SingleFlight
dedup entry (the engine wires the forget into every mutation site — design decisions: dedup
lifecycle), so `unsafe().forgetDedup(keys)` hands them the same tool. That is the shape of any
future addition to the view: a contract-preserving companion, never a new capability.

**`stats()` is the one aggregate the raw table cannot provide** (request-level hit/miss).
Everything else is a raw-table call.

**The local-TopK view returns the detector's `Item`.** `detector().localTopKeys(limit)` answers with
`List<Item>` — the same `(key, count)` record `TopK#list()`/`listTopN()` produce — instead of a
parallel facade record. `Item` is already part of the public `TopK` contract and of the actuator
response, so a duplicate shape hid nothing and cost a per-call mapping plus a second type to keep in
step. `listTopN` builds a detached list, so the snapshot belongs to the caller. _Ruled out:_ a
facade-local view record per observation surface; with one shape the copy is pure overhead.

**Admission governs the L1 store, not the read.** `CacheLoader.isCacheable(K, V)` is consulted
wherever the engine is about to store a value it obtained on the loader's behalf: the read path
(`HotKeyCache`), prewarm / keep-warm renewals, and peer `REFRESH` reloads. An explicit `put` is the
caller's own write and is never filtered. Because the predicate receives both key and value, per-key
admission rules work uniformly across all loader-backed paths. A declined value is answered as "no
authoritative value", so each plane takes its existing fallback — prewarm reports `DECLINED`,
REFRESH degrades to local invalidation with `SyncHook.DegradeReason.DECLINED` — and a value the
application declared non-cacheable is never stored in L1. The predicate must stay cheap and context-free because it now
runs on sync-listener and ordered-dispatcher threads, not only on the read path's load thread; a
REFRESH reload is checked once at the loader call and again at the shared apply gate, which is a
no-op precisely because the predicate is required to be side-effect free. Every engine path funnels
the call through `admitsValue`/`admitsBatchValue`, which is what makes a throwing predicate a refusal
everywhere: the single-key renewal passed a raw `loader::isCacheable` and let the exception escape
onto the keep-warm thread, where its own batch form and every sibling path had already converted it
to a declined value. _Ruled out:_ splitting the SPI into a local loader (with admission) and a cluster loader (without).
Admission is not a data-source property, so the split would codify the bypass instead of closing it;
and both planes must read one loader because a second data source would let a peer write land with a
value the read path would never have produced, breaking version comparison.

**Worker-only mode fails fast.** Data-plane methods throw `ZetaModeException` (exposing
record-style `operation()`, `currentMode()`, and `requiredMode()` accessors); `isCacheAvailable()`
lets callers gate. Silent no-ops hid wiring errors.

**TTL packing round-trips through one unit switch.** The unit-bit / 31-bit-magnitude `int` is
the stored form and `@EqualsAndHashCode` compares it, so `decode` followed by `encode` has to
return the same `int` or a no-op `EntryDraft.of(entry).build()` would produce an entry whose
getters all match but which is unequal to the original. The seconds transition therefore rounds
**up**: a duration just above the millisecond cap decodes slightly longer instead of falling back
into milliseconds, which keeps the decoded duration from ever shrinking below the request and
lands the exact second count back in the seconds unit. `TTL_ENCODE_INFINITE` is
`Integer.MIN_VALUE`, a magnitude no seconds encoding can produce, so the sentinel cannot collide
with a real duration; the accepted range closes at 2^31−1 seconds (≈ 68 years).

**`CacheEntry.toString` never prints the value.** Metadata identifies an entry; the value is an
arbitrary business object that would be expanded — and its PII leaked — by whichever log line,
exception message or debugger dump happened to format the entry.

**`ZetaDecision` stays public and enforces its null contract.** It is the value a decision handler
returns and the wire payload the App applies, so `@Internal` would contradict the extension point.
The Javadoc has always stated that `type` and `cacheKey` are never `null`; the compact
constructor enforces it instead of leaving the promise to convention, which also covers the
factories.

**`hitRate` is derived, never supplied.** `ZetaCacheStats` is a four-component record
`(hitCount, missCount, evictionCount, estimatedSize)` whose `hitRate()` method computes the ratio
from `hitCount`/`missCount` (returning `0.0` when total requests are zero), so a caller cannot
publish a rate that disagrees with its own counters or forget the divide-by-zero case.

**`GetPolicy.stalePolicy` is always non-null (`SOFT_REFRESH` by default); `GetPolicy.create` and
`StalePolicy.orDefault` are gone.** `GetPolicy.defaults()` materializes `StalePolicy.SOFT_REFRESH`,
`GetPolicy`'s compact constructor and `withStalePolicy` reject `null`, and callers or advice layers
construct concrete options through `defaults()` and `with*` / named copy setters (`revalidate()`,
`returnStale()`, `noReport()`, `callerRuns()`). Previously `GetPolicy.create(..., null)` accepted
a nullable tri-state `stalePolicy` alongside positional `long`/`boolean` arguments: callers risked
silently swapping hard/soft or boolean parameters, and four downstream read sites had to
re-normalize `null` through `StalePolicy.orDefault`. Owner: `GetPolicy`, `HotKeyCache`,
`StalePolicy`.

**Policies decide; the framework applies and reports.** The heat plane has one replaceable
strategy: `HotKeyHandler.onHot`/`onCool(HotKeyContext)` returns nothing and receives only guarded
operations plus the applied decision's read-only facts, so a handler can request a prewarm or
re-judge a renewal but cannot write an entry or a deadline directly; `HotKeyListener` observes
applied and skipped decisions. The sync
plane keeps `SyncPolicy.admit`/`settle`, receiving a read-only `EntryView` and the clean
`SyncEvent`, never a write context, a `Batch` or a `CacheEntry` it can mutate. The framework calls
the policy for the effective value event (or each granted clear) only, then applies under the
atomic version/tombstone guards and fires exactly one terminal hook — including `POLICY_REJECTED`
and `POLICY_FAILED` for a refusal or an exception. A `null` policy result is a broken policy: it
logs one WARN and settles as `POLICY_FAILED`. The previous shape handed a policy a mutable write
context; a policy that forgot `context.skip()` left a covered message without its terminal
callback, and one that called `context.value` twice could double-apply a value. Owner:
`HotKeyHandler`, `HotKeyListener`, `HotKeyContext`, `SyncPolicy`, `SyncContext`, `EntryView`,
`SyncEvent`.

**Deployment identity is an instance value, not a JVM-global override.** `NodeIdentity` is a
record Bean resolved per application context; the sync origin header, the worker dedup key and the
stamp clock read that Bean. A static `setInstanceOverride`/`getInstanceId` made two contexts in one
JVM share one identity, so each dropped the other's sync frames as its own echo and the write never
propagated. A context with no configured id still auto-detects one per context.

**The auto-detected instance id carries a per-resolution random suffix.** The fallback is
`{server.port|SERVER_PORT|instance}-{HOSTNAME|local}-{8 hex}`. The host and port are readability,
not identity: `server.port` is absent from the system properties when it lives in
`application.yml`, every container on a host sees the same `HOSTNAME`, and every context in one JVM
sees the same process UUID. Any of those pairs made two instances resolve the same id, which then
gave them the same queue name (competing consumers, each losing most invalidation messages) and the
same derived 10-bit node id (equal stamps in one millisecond). A random suffix per call is the only
component that is unique by construction. Owner: `NodeIdentity.autoInstanceId`,
`ZetaFacadeAutoConfiguration`, `WorkerAutoConfiguration`.

**Validation happens before any cache work, at one boundary.** A blank single key throws
`IllegalArgumentException`, a null callback `NullPointerException`, a negative TTL or top-K limit
`IllegalArgumentException`. Collection arguments are validated element by element at the same
boundary and **filtered instead of rejected**: every collection verb drops the null/blank
elements and collapses duplicates in first-seen order before the engine is called, and an
all-invalid collection is a no-op. `forgetDedup(String...)` and `putAll` reject instead: a raw
dedup mutation names exact slots and a batch write is caller intent, so neither may be partially
applied. The asymmetry is deliberate — a batch assembled from a query result legitimately contains
no-key rows, while a blank single key is a direct caller error. `CacheKeysPolicy` owns both halves
of the rule (`invalidCacheKey`, `distinctValidKeys`); the engine assumes valid, distinct keys on
every path, single-key and collection alike.

`GetPolicy` carries no TTL and no lazy supplier, so the facade forwards the caller's policy
untouched and the engine resolves a fill's lifetime once at commit (`commitRead`: the plan's static
`TtlDeclaration`, inheriting any `0` side from the key's pattern `TtlContract`, then the pattern
contract, then the live global defaults). A batch of pure hits resolves no lifetime and an empty
collection needs no TTL validation before the engine is consulted. The previous shape validated lazy
(SpEL-backed) TTL suppliers at first use inside the deleted `ReadContext` and resolved them per
call; reading a TTL from a read call was the behavior removed when reads stopped declaring lifetimes.
Owner: `DefaultZeta.getAll*`, `HotKeyCache`, `HotKeyCache.commitRead`.

**The decision context carries the event facts; the callback signature carries nothing else.**
`HotKeyHandler.onHot`/`onCool` take one argument. `HotKeyContext` exposes `decision()`,
`newlyHot()` and `fromSnapshot()` beside the guarded operations, so a new per-decision fact is a
getter rather than a fourth parameter on a method every handler overrides. A context is created per
invocation and never memoized per key: the facts belong to one applied decision, and a cached
instance would answer a later handler with the previous event's `newlyHot`. `newlyHot()` is `false`
on a COOL context, which is truthful — a COOL grants nothing. The previous shape passed
`(decision, context, newlyHot)`: a repeat HOT and a first grant reached the handler through a
positional boolean every override had to restate, and the next fact would have broken every
override again. Owner: `HotKeyContext`, `HotKeyContextFactory`, `HotKeyHandler`,
`WorkerListener.invokeHandler`.

**A cancellation is a re-judgment, not a switch.** `HotKeyContext.cancelKeepWarmIfCold` and its two
internal callers — `WorkerListener`'s passive lease end and its dispatch-rejected COOL — delegate to
`WarmScheduler.cancelIfCold`, which resolves the key's policy and drops the task only when the
keep-warm trigger no longer accepts any live heat signal. The unconditional `cancelKeepWarm()` is
gone: it held only until the next read, write or admission re-armed the task from that same
trigger, so a handler that believed it had stopped the renewal watched the next tide restore it.
Deleting it also removed a context allocation from those two paths, which hold a lease or a
rejected decision and never needed the guarded operations. Owner: `HotKeyContext`,
`HotKeyHandler`, `WarmScheduler.cancelIfCold`, `KeepWarm.cancelIfCold`,
`WorkerListener.cancelColdRenewal`.

**Eligibility is answered by the action, not by a sibling predicate.** `HotKeyContext` exposes
`armKeepWarm(): boolean` and the `prewarm(...)`/`renew(...)` family returning
`CompletableFuture<WarmOutcome>` instead of `canPrewarm()`/`shouldKeepWarm()`/`isTtlPrewarmable()`
predicates. The action already re-checks the resolved policy, so a companion predicate would be a
second copy of the same gates and would drift from the copy that decides; a predicate that answers
"yes" while the action refuses is worse than no predicate at all. The same rule retired the side
effect that made a prewarm arm a renewal for a resident key: an action named for one job does only that
job, the store path does not offer a prewarm to the warm scheduler, and the default `onHot` branches
on `hasLiveEntry()` and calls `armKeepWarm()` separately. Previously a handler calling the prewarm
action on an absent key could neither observe nor prevent a renewal armed for a resident one, and
"renew only" had to be expressed through an action named "prewarm". Owner: `HotKeyContext`,
`HotKeyHandler.onHot`, `HotKeyCache.warmAsync`, `WarmScheduler.scheduleIfEligible`.

**A key is compared as written, because nothing rewrites it.** There is no namespace to decode:
`HotKeyContext` sees the caller's key, a `SyncEvent` names the key or prefix a peer sent, and the
circuit-breaker shard is the longest matching pattern's literal (see _Load protection_). A policy
that branches on a family writes `key.startsWith("users:")` — the same text the read stored. The
shipped shape exposed `logicalNamespaceOf` (`users` for `5:users[J:42]`) precisely because the
physical key carried a length segment and a body marker, and `HotKeyContext.namespace()`,
`SyncEvent.namespace()` and the breaker shard all delegated to it; the two forms then had to be kept
apart, because a comparison against the physical form answered `false` for every key.
`SyncEvent.affectsPrefix` keeps the one real question of that shape — may this clear touch keys under
this prefix — and answers it with `startsWith` in **both** directions: a clear's prefix may reach
into the queried family (`"users:"` covers `users:42`) or stop short of it and sweep the family from
its start (`"users"` also covers `users:42`). Flat keys have no mutually exclusive prefixes, so a
one-way test would let a wider clear silently miss the keys it sweeps; the price is that the caller
owns the separator, and asks with `"users:"` when `user_audit` must not match.

The test itself lives in `CacheKeysPolicy` (`startsWith`, `requireValidPrefix`), beside the flat-key
and nesting-prefix rules it is derived from, and the four callers — `HotKeyContext.inPrefix`,
`HeatLease.inPrefix`, `WorkerDecision.inPrefix`, `SyncEvent.affectsPrefix` — answer with it instead
of each carrying a private helper. **An absent prefix is an invalid argument, not a null dereference
and not a wildcard**: the separate `Prefixes` helper threw `NullPointerException` for `null` and
`IllegalArgumentException` for blank, while `Zeta.clearPrefix(null)` and `KeyPattern.parse(null)`
threw `IllegalArgumentException` for both, so one caller mistake produced two exception types
depending on which prefix method it reached, and a handler's `catch (IllegalArgumentException)`
missed half of them. The blank case is the one that matters most — `startsWith("")` is true for
every key, so a handler fed a missing configuration value would keep-warm, tag and sweep the whole
table — and it is refused at the same boundary as the null. Owner: `CacheKeysPolicy.startsWith`,
`CacheKeysPolicy.requireValidPrefix`, `HotKeyContext.inPrefix`, `HeatLease.inPrefix`,
`WorkerDecision.inPrefix`, `SyncEvent.affectsPrefix`.

**An admission that fits the event never leaves a stale entry.** `INVALIDATE_LOCAL` on an INVALIDATE
used to be settled as `POLICY_FAILED` and skip the eviction, while the same answer on a clear was
accepted as `PROCEED`. A policy that answered "invalidate locally" for a whole prefix family therefore
left the peer's stale value resident on every INVALIDATE, and the only trace was a skip reason that
looked like a broken policy. The event already removes the local copy, so the answer now proceeds
on INVALIDATE and the clear family alike; only a value event degrades. `POLICY_FAILED` keeps its
real meaning: an unactionable `SyncPolicy.ValueAction` or a throwing policy. Owner:
`SyncContext.applyInvalidate`, `SyncPolicy.Admission`.

**`WarmRegistry.pattern` uses a scoped Lambda DSL that publishes on return and seals in `finally`.**
`DefaultWarmRegistry.pattern(pattern, spec)` builds a `Registration`, passes it to
`spec.accept(registration)`, seals it in `finally`, and calls `publish()` on normal completion
(rejecting empty declarations that specify no loader, trigger, or TTL). Any late mutation against an
escaped `KeyRegistration` reference fails immediately with `IllegalStateException`. Previously
`WarmRegistry.pattern(String)` returned an unsealed builder requiring `.register()`, tracked by
`DefaultWarmRegistry` and checked late at freeze by `assertFullyRegistered` — a configurer that
forgot `.register()` deferred failure until `warmRegistryFinalizer` (or silently dropped the rule)
and left escaped builders mutable. The same `KeyRegistration` accepts a triggers-only declaration
when an inherited prefix, fallback loader, or annotated `warmPattern` supplies the loader; freeze
still rejects an active trigger with no loader anywhere. Owner: `WarmRegistry`,
`DefaultWarmRegistry`, `ZetaAutoConfiguration.warmRegistryFinalizer`.

**A pattern's static TTL is declared once, and an undeclared one inherits.** `KeyRegistration.ttl`
pins a pattern's lifetime, `KeyPolicyRegistry` refuses a second, different one for the same pattern,
and freeze fills an undeclared TTL from the nearest wider prefix before falling back to
`zeta.local.hard-ttl-ms`. Without the inheritance a pattern populated only through the programmatic
verbs resolved to the global default on every path that builds an entry with no invocation to ask:
`HotKeyContext.prewarm`, the keep-warm renewal and — the one that bites hardest —
`SyncContext.writePeerValue`, where a cold peer receiving a value event stored the key under the
global 5min while the writer had written it for 30s. The same key then lived under two lifetimes and
nothing failed; the drift surfaced only as an entry outliving its source by an order of magnitude.
Two declarations are refused rather than ranked because a TTL is not a trigger: a YAML override may
stop a prewarm and leave every entry's lifetime untouched, whereas two TTLs mean two owners and the
loser would be silently inert. A dynamic baseline is refused one step earlier for the same reason:
the annotated methods already disagree, so accepting a programmatic value would declare the
disagreement resolved and re-enable a cold prewarm that could load under a lifetime one of them
never declared. The builder accepts only real durations (>=1ms) and spells "no soft window" as
`null`, so `ofNanos(500)` fails instead of truncating to `0`. Owner: `WarmRegistry.KeyRegistration`,
`KeyPolicyRegistry.registerProgrammaticPattern`, `SyncContext.writePeerValue`.

**No internal type appears in a public signature.** `HotKeyContextFactory` moved out of
`HotKeyContext`, so the extension interface no longer publishes a factory over `HeatView`, the
cache and the policy registry; `WarmRegistry.create` moved to the `@Internal`
`DefaultWarmRegistry`; `HeatTrigger.matches(HeatView, String)` became
`HeatView.matches(HeatTrigger, String)`, which keeps the public `HeatTrigger` free of the internal
heat view while `matches(boolean, boolean)` remains the composition primitive a caller can use with
values it already has. `TtlContract` keeps its `@Internal` off only because `KeyPolicyView` publishes
it through `Zeta.warm()`, while `SyncEntry` and `Batch` gained it because they are
transport and reduction shapes the policy never sees. The snapshot factory followed the same rule
once it was observed to break it: `EntryView.of`/`snapshot` took a `TtlPolicy`, so the pair moved
onto `TtlPolicy` itself (`view(entry, now)` / `snapshot(table, key)`) rather than into a wrapper
class — a record that publishes an internal collaborator through a static factory publishes it
exactly as a field would, and the one collaborator that owns the arithmetic already held the table
handle the key form needs. Two snapshot factories (a wrapper's `of`/`snapshot` and the policy's own
`view`) drifted into near-duplicates, and the wrapper's copy was reachable from no caller at all.
Owner: `HotKeyContextFactory`, `DefaultWarmRegistry`, `HeatView`, `TtlContract`, `EntryView`,
`TtlPolicy.view`, `TtlPolicy.snapshot`.

**Every collection verb de-duplicates at the boundary, and `CacheKeysPolicy` is the one place that
does it.** The verbs used to split: a filter that preserved duplicates (the read path coalesces a
repeated key through `SingleFlight`, and a caller may legitimately pass a list with repeats) beside
per-verb private distinct sets. `cache.refresh` bypasses `SingleFlight` entirely, so
`refreshAll(List.of(k1, k1, k1), loader, true)` fanned out three concurrent source loads for one
entry, bumped its version three times and broadcast three synchronous refresh hints, and an
invalidation of `[k1, k1]` allocated two stamps, ran two local removals and emitted two wire entries
for one key. A list whose distinct count was one — `[k1, k1]` — also missed the single-key inline
fast path in `refreshBatch` and paid a thread-pool hop for nothing. `distinctValidKeys` is now the
only filter: it keeps first-occurrence order, drops null and blank elements, allocates no set for an
empty or single-element collection, and answers a concurrent collection through one iterator. The
engine below it therefore assumes distinct valid keys on every path, single and collection alike.
Owner: `CacheKeysPolicy.distinctValidKeys`, `DefaultZeta.refreshAll`, `DefaultZeta.invalidateAll`.

**A read's stale policy and its reporting flag are declarations, not fallbacks.** `@ZetaCached`
exposes both, and `CachePlan.readPolicy` remains the single place that turns them into a
`GetPolicy`. A `REVALIDATE` on a pattern whose `softTtl` is a constant `-1` fails at plan
resolution: there is no window to be stale against, and the engine's disabled-window rule would
otherwise degrade the declaration to `RETURN` on every read — a quiet loss of the one thing the
attribute was asked to do. Owner: `ZetaCached`, `CachePlan.Read.of`, `CachePlan.readPolicy`,
`PlanResolver`.

**Batch refresh with one shared loader uses `BatchCacheLoader` and `RefreshPolicy`, eliminating
N+1 and fixing transaction scope.** The former `refreshAll(Collection, CacheLoader, boolean)`
fanned out N separate `loader.reload(key)` calls onto `hotKeyExecutor`, turning a homogeneous batch
refresh into N+1 downstream queries and detaching every task from an active Spring transaction
(worker threads saw no thread-local transaction). Replacing it with `refreshAll(Collection,
BatchCacheLoader, RefreshPolicy)` aligns batch refresh with `getAll(Collection, BatchCacheLoader,
GetPolicy)`, executes one `reloadBatch` call under one `TransactionSupport.run(policy.immediate(),
...)` boundary and one pre-read stamp, preserves each live resident's TTL, and honors per-key
`isCacheable`. Heterogeneous per-key `refreshAll(Map, RefreshPolicy)` and pattern-loader
`refreshAll(Collection, RefreshPolicy)` continue sharing `DefaultZeta.refreshBatch`. Owner:
`Zeta.refreshAll`, `DefaultZeta.refreshAll`, `HotKeyCache.refreshAll`, `RefreshPolicy`.

**One batch read verb, one batch SPI, and batched soft refresh.** The former four-family batch
read split (`getAll(Function)`, `getAllLoaded(CacheLoader)`, `getAllBatch(Function<Set, Map>)`, and
`getAllBatchLoaded(BatchCacheLoader)`) forced callers to pick between N+1 point loads, missing
`isCacheable` admission, or missing reload hooks — and even `getAllBatch`/`getAllBatchLoaded`
dispatched soft-expired background refreshes one key at a time inside the probe loop, turning a
stale batch into N background queries and N refresh-limiter permits. `Zeta` now exposes a single
`getAll(Collection<String>, BatchCacheLoader<String, V>, GetPolicy)` verb backed by
`HotKeyCache.getAll`. Because `BatchCacheLoader` is a `@FunctionalInterface` with
`loadBatch(Set<K>)`, plain lambdas (`zeta.getAll(keys, missing -> repo.findAll(missing))`) work
directly with zero overload ambiguity, while `BatchCacheLoader.admitting(...)` / `reloading(...)`
and `reloadBatch(Set<K>)` carry admission and shard-batched background reload through
`BackgroundRefresher.triggerBackgroundRefreshBatch` + `BackgroundReloader.reloadShard` (one breaker
admission and one limiter permit per shard, with per-key `RefreshTicket` dedup and `renewHard`
preservation). Owner: `Zeta.getAll`, `DefaultZeta.getAll`, `BatchCacheLoader`, `HotKeyCache.getAll`,
`DefaultBackgroundRefresher.triggerBackgroundRefreshBatch`, `BackgroundReloader.reloadShard`.

**A named predicate replaces a repeated pair.** `EntryView.isLive(view)` is the null-safe
"present and not past its hard deadline" test, and `SyncType.isRefresh()`/`SyncEvent.isRefresh()` is
the one definition of the value-reloading path. Both replaced idioms that call sites copied by hand
— the null check was easy to drop, and checking `type() == REFRESH` by hand (or previously checking
`PUT || REFRESH`) is the kind of condition policies forget to update alongside `isClear()`. Owner:
`EntryView`, `SyncType`, `SyncEvent`.

**Concise domain names replace redundant prefixes on records and batch invalidation.**
`WorkerDecision.cacheKey` became `WorkerDecision.key()`, `DecisionStamp`'s
`decisionVersion`/`decisionNodeId`/`decisionEpoch` became `(version, nodeId, epoch, kind)`, and
`Zeta.invalidate(Collection)` became `Zeta.invalidateAll(Collection)` (matching `getAll`, `putAll`,
`peekAll`, `refreshAll`). Dropping repeated type prefixes removes boilerplate at every call site
without weakening disambiguation, and aligning `invalidateAll` makes every batch verb share the
`*All` naming rule. Owner: `WorkerDecision`, `DecisionStamp`, `Zeta`, `DefaultZeta`.

## Configuration surface

**Spring metadata is hand-maintained and must match the properties the code reads.** Each module's
`META-INF/additional-spring-configuration-metadata.json` is the IDE-facing contract for properties
Boot cannot infer from a plain getter/setter: name, type and default must agree with the
`@ConfigurationProperties` field — or, for a condition-only gate, the `@ConditionalOnProperty`
annotation — and with `docs/CONFIG.md` / `docs/CONFIG.zh.md`. A live property missing from the JSON
is invisible to completion; an entry left behind by a removed property is a phantom knob, which is
why a field no code reads is deleted rather than documented. The 2026-10 cleanup deleted entries for
properties that no longer exist (Redis, lock, SRE, `shard-count`) and added the missing
`detect-interval-ms`, `node-id`, `max-tracked-keys` and `epoch-file` entries (`put-allowed-packages`
was later removed alongside value-carrying `PUT`).
Owner: `ZetaProperties`, `WorkerProperties`, `CacheSyncProperties`, `WorkerListenerProperties`.

**Bean Validation constraints match the field's type and the cross-field relation.** Floating-point
knobs use `@DecimalMin` / `@DecimalMax`; `@Min` / `@Max` do not support `double`, and with
`spring-boot-starter-validation` on the classpath Hibernate Validator throws
`UnexpectedTypeException` while binding `ZetaProperties`, so the application fails to start even
though the default value is valid. Positive integer limits use `@Min(1)`. The circuit breaker's
`windowTimeMs >= windowBuckets` is an `@AssertTrue` because a per-field range cannot express the
relation; without it the invalid pair survives binding and crashes at the first
`CircuitBreaker` construction, long after the operator could connect it to the configuration.
Owner: `ZetaProperties`.

**Nested transport settings are validated at binding time.** `@Validated` on `TransportProperties`
and `@Valid` on its `grpc` and `workers[]` fields is what makes the class's `@Min` / `@Max` /
`@NotBlank` constraints run at all; without them a port of `0` or a blank Worker address survived
binding and failed later in the transport, or silently used a value the operator never saw accepted.
The validation is at the configuration boundary, so the discovery and tuning code may assume the
values are in range. Owner: `TransportProperties`.

**A nested configuration block is a live instance that cannot be rebound.** `broadcast`,
`reportConsumer`, `heartbeat`, `detection` and detection's `window`/`defaults`/`cooling`/`limits`
are `final` with a live value, like `TransportProperties.dns`. A mutable field with `@Valid` is
not enough: an empty block (`zeta.worker.broadcast:`) binds the field to `null`, Bean Validation
skips a `null` value, and the first reader — the dispatcher and broadcaster beans or
`DetectionSettings` — dies with a bare `NullPointerException` while the context is still being
created. A final field gives the loader a nest to bind into and makes `null` unrepresentable, so no
reader carries a check that the configuration layer cannot actually honour. Owner:
`WorkerProperties`.

**The default detection rule is supplied by the application, not by the packaged
`application.yml`.** Spring merges configuration sources per leaf key, so a shipped
`defaults.cool.cool-qps` survived an operator's switch to `COOL_FOR_EXPIRE` (whose only legal fields
are `strategy` and `cool-after`) and the startup validator rejected the mixture; a container driven by
environment variables had no way to unset the inherited keys at all. `WorkerDetectionDefaults` — an
`ApplicationEnvironmentPreparedEvent` listener registered by `WorkerApplication` — binds
`zeta.worker.detection.defaults` and adds the fallback rule as the lowest-precedence source only when
nothing is bound. One configured key therefore makes the block the operator's own, and the validator
reports an incomplete rule by name instead of the listener completing it silently. Owner:
`WorkerDetectionDefaults`, `application.yml`.

**A Worker context does not build App-only beans, and a fatal error is not a task failure.**
`ZetaFacadeAutoConfiguration#zeta` (`zeta` bean, replacing `hotKey`) and `clusterHealthView` (along
with `nodeIdentity`, `hotKeyScheduler`, and `stampClock`) are conditional on
`zeta.worker.enabled=false`, while `ZetaFacadeAutoConfiguration#zeta` resolves `TopK` via
`appTopKProvider.getIfUnique(defaultTopKProvider::getIfAvailable)` (so a single custom `TopK` bean
wins without ambiguity, falling back to `@Qualifier("heavyKeeper")` when multiple exist) and binds
`@Qualifier("hotKeyExecutor")` for bulk refreshes; the maintenance tick rethrows a
`VirtualMachineError` instead of reporting it as a failed tick. The failure this closes: a Worker
started a facade and a health view it never used, and printed the "min-alive-workers is not
configured" warning about a threshold that deployment does not have — the first line an operator
reads on a Worker start, and a false one — while an `OutOfMemoryError` swallowed by the tick guard
left the scheduler running a task that could no longer allocate, with no OOM on the console. Owner:
`ZetaFacadeAutoConfiguration`, `ZetaSchedulingConfiguration.scheduleGuarded`.

## Locking

**Two domains, one acquisition order.** (1) HeavyKeeper sketch stripe monitor, (2) HeavyKeeper
admission lock. A path inside a higher-order lock must never acquire a lower-order one. Admission
and fading take (1) then (2); the cache and the window table use `ConcurrentMap.compute` and take
neither. This is the only lock-ordering rule in the codebase, and it is what makes the components
composable without a global lock.

**Cache-level atomicity uses no explicit locks.** Every read-modify-write goes through
`ConcurrentMap.compute`, which gives per-key atomicity and keeps the fast path lock-free for
readers. The version guard is re-checked inside the compute, so a decision made on a stale
reference cannot overwrite a concurrent write.

Owner: `HeavyKeeper`, `HotKeyCache`.

## Executors

**Pool roles are not interchangeable.**

| Pool                        | Work                                      | Saturation policy     |
| --------------------------- | ----------------------------------------- | --------------------- |
| `hotKeyExecutor`            | bulk refresh fan-out, isolated cache work | `CALLER_RUNS` allowed |
| `interruptibleLoadExecutor` | read-miss loads and background refresh    | abort                 |
| `zetaSendExecutor`          | broadcast sends                           | abort                 |

`CALLER_RUNS` is honoured **only** on `hotKeyExecutor`. On the load pool the caller would block
inside SingleFlight's mapping function while holding a Caffeine bin lock, and `orTimeout`'s
interrupt would land on the business thread. On the send pool the caller is the commit thread,
so a saturated transport would stall transaction commit — the exact failure the deferral exists to
prevent. Configuring `CALLER_RUNS` there is ignored with one startup WARN, never silently
downgraded.

**`refreshAll` joins the tasks it accepted before rethrowing.** Submission and execution are two
failure domains: a rejection, or an `Error` thrown by the executor while the fan-out is still being
submitted, must not let the call return while keys it already dispatched are still refreshing in
the background, or the caller's failure path observes a cache mid-batch and a retry races the
abandoned batch. The loop records the admission failure, stops on `RejectedExecutionException` or a
fatal `Error`, and a `finally` joins every accepted future before the first failure is rethrown;
the rest are attached as suppressed, and a failed attachment is ignored so diagnostics cannot
replace the primary cause. The previous shape caught only `RuntimeException`, so a submission-time
`Error` skipped the join entirely and returned with accepted tasks still live.

A single-entry batch runs inline on the calling thread: a task, a queue hand-off and a future would
add latency without parallelism. A fan-out task that catches an `InterruptedException` from a
sneaky-throwing supplier restores the interrupt bit before recording the failure, so the pool thread
does not silently lose a cancellation signal while the batch keeps settling.

**The fan-out runs at the transaction boundary, not on the caller's thread.** A transaction-bound
`refreshAll` defers the whole batch through `TransactionSupport.run(false, …)`: a fan-out task runs
on a pool thread with no transaction context, so dispatching before commit would publish and
broadcast a value the transaction can still roll back. Validation and the loader snapshot stay
eager (they are caller errors, not per-key failures); outside a transaction the same wrapper runs
inline, and the after-commit guard keeps each per-key refresh from deferring a second time.
Owner: `DefaultZeta.refreshAll`.

**A load timeout is an execution budget, not a queue deadline.** `InterruptingAsync` arms the
timeout when a pool thread starts the task, so queue wait is not charged against the reader.
Anchoring the clock at submission made batch semantics depend on pool depth: the tail of a
`getAll` on a busy pool resolved `SUPPRESSED_TIMEOUT` without its reader ever running. Queue
saturation is an admission problem and must surface as one, not disguised as a data-source
timeout. A task that never starts never times out; callers that need a bound on queue wait own
admission control. A non-positive budget is refused at submission (`timeout > 0`), so a zero
budget cannot complete the future inline and then still run the supplier. The task future
overrides `completeExceptionally` and `cancel` instead of
registering a `whenComplete` consumer: a bare `TimeoutException` is the budget's own completion and
interrupts the recorded thread, while a supplier failure arrives wrapped in `CompletionException`
and is not mistaken for it. The timeout completes the future **before** interrupting: a reader that
catches the interrupt can otherwise return and win the race with `complete(value)`, turning a budget
timeout into a loaded value. One guarded `state` reference carries the phase — queued supplier →
running thread → null — so the interrupt and the task exit are mutually exclusive, the supplier is
released when `run()` takes it or a cancellation clears the phase, and each task costs one object
instead of three fields, and the budget is stored once in nanoseconds so the time unit is not
retained as a second field. Owner: `InterruptingAsync`, `SingleFlight`.

**The refresh semaphore must stay below the load pool.** Background refreshes and read-miss
loads share `interruptibleLoadExecutor`, so a `refresh-max-pools` value at or above the pool's
max size bounds nothing: refreshes take every thread and read-miss loads queue behind them. The
default derives half the effective load-pool maximum (`refresh-max-pools = 0` →
`max(1, loadMax / 2)`), and a configured value above it is clamped with one WARN — the pool, not the
semaphore, is the real bound. The earlier default (100 against a 32-thread pool) read as a limit
while providing none. Owner: `ZetaProperties.effectiveRefreshMaxPools`, `ZetaAutoConfiguration`.

**The load and send pools have their own size knobs.** Both inherit the shared
`executor-*-size` defaults, but a slow data source needs a wider load pool while the send pool's
queue capacity is the bound on frames in flight per session. Sharing one pair meant widening the
load pool also enlarged the send pool and pushed more frames at the transport; the
`load-executor-*` and `send-executor-*` overrides keep the two decisions independent. `0` is the
inheritance sentinel, and each effective pair is validated before a pool is constructed. Owner:
`ZetaProperties`, `ZetaAutoConfiguration.newPool`.

**The send pool drains before it is forced down.** An immediate `shutdownNow()` on context close
discards queued INVALIDATE/PUT broadcasts that were submitted after a committed transaction — the
other nodes keep stale entries until the hard TTL for no reason. `zetaSendExecutor` therefore uses
`ElasticThreadPool.shutdownGracefully()`: stop admission, await termination for three seconds, and
only then force the remainder. The budget is short enough that a wedged stream cannot delay
shutdown indefinitely. Owner: `ElasticThreadPool.shutdownGracefully`,
`ZetaAutoConfiguration.zetaSendExecutor`.

**`ElasticThreadPool` uses Tomcat's core→max→queue→reject ordering.** The JDK's
core→queue→max ordering lets a bounded queue starve the growth the pool was sized for. Its
`submittedTasksCount` admission accounting is symmetric on every path that never reaches
`afterExecute`: rejection (including a handler that throws an `Error` — the compensation is a
`finally`), a non-rejection failure such as a throwing `ThreadFactory` or `Thread.start` failing,
`remove`, `purge` (each cancelled queued `Future` is removed and counted), and `shutdownNow`.
`setMaximumPoolSize` re-derives the admission ceiling; the queue reads `getMaximumPoolSize()` from
the executor on every thread-creation decision, so runtime resizing needs no mirror field to keep
in sync.

**The submission counter is balanced by the one site that owns each path.** A submission can die in
three places, and exactly one of them subtracts it. The internal rejection handler subtracts _after_
the user handler returns: a returning handler (`CallerRunsPolicy` — which
no longer runs inline once the pool is shutting down — or a discard policy) leaves the counter
balanced, while a throwing one (Abort, or an `Error` escaping an inline run) never reaches that
line and `execute`'s finally rolls the same submission back; a task the handler forced into the
queue is neither, and the later `afterExecute` balances it. `remove` subtracts a task it actually
dequeued, because that task can never reach `afterExecute` — except in
`ThreadPoolExecutor.execute`'s shutdown recheck, which calls the virtual `remove(command)` only to
`reject(command)` on the same thread and hands that decrement to the handler above. Without the
exception one submission was subtracted twice, and the counter under-counted its in-flight tasks on
every removal in the shutdown window. The recheck is recognised by its caller frame, and only after
`isShutdown()` already answered true — the JDK calls `remove` from `execute` in no other state — so
the walk runs on the shutdown path alone. The previous shape kept a per-submission `ExecFrame` in a
`ThreadLocal`: a frame object plus a `ThreadLocalMap.Entry` allocated, a `remove()` executed and a
stale-entry expunge run on every ordinary submission, for a discriminator needed only while the
pool is closing. Owner: `ElasticThreadPool.execute`, `remove`, `InternalForceQueueHandler`.

**`purge` iterates the queue instead of snapshotting it.** The JDK's `purge()` removes cancelled
futures through the queue iterator and never calls `remove(Runnable)`, so the override must
compensate them itself. It walks the queue's weakly consistent iterator — no `toArray` array
allocated on every call, including the empty and the nothing-cancelled cases — and subtracts only
the removals `queue.remove` actually won; a worker or a concurrent purge that won the race owns the
other compensation. The JDK iterator's own `remove()` stays unused: it returns `void`, so it cannot
report which side won the unlink, and decrementing on it could under-count a task a worker had
already taken. Owner: `ElasticThreadPool.purge`.

**The admission ceiling saturates.** `queueCapacity + maximumPoolSize` is computed as a `long` and
capped at `Integer.MAX_VALUE`, and a negative capacity is rejected. A plain `int` sum overflowed to
a negative ceiling for a large `queueCapacity`, and the over-cap pre-check then rejected every
submission. Owner: `ElasticThreadPool`.

**Force-and-shutdown share one lifecycle lock, and a forced task gets a consumer.** `ElasticTaskQueue.force`
checks `isShutdown()` and offers in one critical section; `shutdown()` and `shutdownNow()` take the
same lock around the STOP/SHUTDOWN transition. Without the `shutdown()` override, a forced task
could slip into the queue after the last worker exited and before the pool reached `TERMINATED`, never
run, and leave its admission count permanently incremented. After a successful insert, `force`
starts a core worker when no worker exists; if the pool has no core thread to start and no live
worker, it removes the task and returns `false` so the caller's handler runs instead of leaving an
undrainable queue behind. Owner: `ElasticTaskQueue.force`, `ElasticThreadPool.shutdown`.

**`offer()` decides from lock-free counters first.** `ThreadPoolExecutor.getPoolSize()` takes the
pool's single `mainLock`, so calling it on every submission serialises the lock-free transfer
queue behind one monitor. The queue therefore short-circuits twice without it: fewer outstanding
tasks than core threads means an idle core thread (queue), and a fixed-size pool (`core == max`)
has no growth step to force (queue). In the elastic range it first tries a direct transfer to a
worker already waiting in `take()`/`poll()`: a successful transfer proves the queue was empty and
`submitted <= poolSize`, so the size read could not have changed the decision from "queue" to
"grow" — it only removes the `mainLock` acquisition. Only a failed transfer reads the pool size,
where the answer can actually change the decision. Owner: `ElasticTaskQueue.offer`.

**The internal force is a boolean, not an exception.** `ElasticTaskQueue.force` returns
`false` when the pool is shutting down; the executor's only caller is its own rejection handler,
which would immediately swallow a `RejectedExecutionException`. A normal return removes the
exception's stack capture from the shutdown path and leaves the shutdown check in one place.
The queue is still attached exactly once; an unattached `force` also returns `false` rather than
throwing.

**`ZetaExceptionHandler` is the single failure sink** for executor tasks (thread-local →
inheritable → default → WARN-log fallback) and never throws. It resolves the handler exactly once
and passes the call-site context through `ZetaExceptionHandler.Handler#handleException(String, Throwable)` —
a default method, so a single-arg lambda remains a valid handler — and a handler that throws is
reported at ERROR with the original throwable attached as a suppressed exception: a broken
monitoring SDK must not make the task failure disappear from diagnostics. Inheritable handlers are
copied at thread-creation time by the thread that spawns the worker, not registered pool-wide;
`setDefaultExceptionHandler` is the process-wide path. Handlers must not throw: they run on paths
that are already handling a failure. `ZetaExceptionHandler.Handler` and `ZetaExceptionHandler` are
supported extension points, not `@Internal`: the documented Micrometer/alerting use requires
application code to implement and register them.

Owner: `ZetaAutoConfiguration`, `ElasticThreadPool`, `ZetaExceptionHandler`.

## Scheduling

**A warm cycle's placeholder is counted by one owner and by edge, not by observation.** `KeepWarm`
keeps an exhausted placeholder per data version so a failing source is not re-hit on every tide, and
`exhaustedPlaceholders` gates the cleanup pass. The count moves on exactly two atomic state edges,
both owned by `WarmTask` itself: `ARMED -> EXHAUSTED` (increments) and `EXHAUSTED|ARMED -> CANCELLED`
(decrements, reporting whether it was exhausted). Every removal path — replacement by a newer
version, COOL, invalidation, `cleanUp`, shutdown, retirement after a fire — goes through the same
`cancelTask` helper. Two failures this closes. A positive leak: a placeholder replaced by a newer
write, retired by a `plan == null` entry, or removed by COOL never decremented, so the count stayed
above zero forever and every maintenance tick walked up to `max-tasks` entries for nothing. A
negative underflow: `cleanUp` decremented inside a `removeIf` predicate, which runs _before_ the
map's own removal, so a concurrent `cancel` of the same entry decremented again — the counter fell
below zero (`get() == 0` then never held), and cleanup was skipped permanently while real
placeholders kept consuming the task budget. Owner: `KeepWarm.cleanUp`, `KeepWarm.cancelTask`,
`WarmTask`.

**A retried renewal never resurrects a cancelled cycle.** `retryAfterBackoff` installs its retry only
when the map still holds _that_ task instance; a missing entry means the cycle was ended while the
renewal was in flight (a COOL verdict, a newer write, a shutdown), and re-creating it there resumed a
warm loop the application had already stopped. The closed check is re-run after the `compute`, the
same way the arming path does it, so a shutdown that lands mid-compute cannot leave a retry in a
delay queue nobody will drain. A replacement cycle also starts with `retries = 0` instead of
inheriting the old version's count: inheriting it handed a freshly written hot key a permanently
exhausted back-off budget, so its first limiter refusal retired it. Owner: `KeepWarm.retryAfterBackoff`,
`KeepWarm.scheduleWithPolicy`.

**Fixed-rate work is phase-anchored.** `PeriodicScheduler` keeps the cadence fixed to
the original phase; a run that overshoots skips every missed slot and lands on the next slot of the
original grid — no drift, no catch-up burst, and a slow run does not permanently shift the phase. `scheduleWithFixedDelay` is completion-relative. A task exception is routed to
the handler chain and never kills the cadence; `remove(originalCommand)` stops a periodic chain
by the original task. The chain's future reports `isDone()` only at terminal end — cancelled, or
ended by executor shutdown — never per-link: judging the current link would read done between a
link finishing and the next being scheduled, flickering on every healthy chain. `get()` waits for
that terminal state: a healthy chain has no per-run result, so it blocks until cancellation or
shutdown, exactly like the JDK's periodic future. The previous shape delegated to the current
link's `get()`, so it returned `null` while `isDone()` was still false; a generic `Future`
consumer — a timeout wait, `invokeAll`, a test harness — read that as completion and acted on a
live chain. A caller that needs "wait for one run" owns a latch in the command, not the chain
future. Owner: `PeriodicChain.get`.

**A Worker process runs no application infrastructure.** The facade auto-configuration is
always active because the `Zeta` singleton and the JVM-wide `TimeSource` lifecycle are context-wide,
but three of its beans are app-only: the deployment identity, the data-version `StampClock` and the
shared `hotKeyScheduler`. A Worker is not an application — it stamps no data versions, publishes no
reports and owns no L1 table — yet it created all three: an identity nothing read, a clock no decision
carries, and an eight-thread pool on which it scheduled exactly one period task. The identity had a
second cost: the Worker resolved its own node id through a third fallback into
`zeta.local.instance-id`, a property that deployment never sets, so the heartbeat stamp and the epoch
file name could disagree with the decision node after a `NodeIdentity` re-resolution. The Worker now
resolves its id from `zeta.worker.node-id` then `INSTANCE_ID` only, and its repair sweep runs on a
one-thread `workerSweepScheduler` next to the control-plane thread. Owner: `ZetaFacadeAutoConfiguration`,
`WorkerAutoConfiguration.workerIdentity`, `WorkerAutoConfiguration.workerSweepScheduler`.

**A chain publishes its next link before a worker can see it.** `PeriodicScheduler`
overrides `ScheduledThreadPoolExecutor.decorateTask` and installs the chain's `current` reference
there: the JDK calls that hook synchronously before `delayedExecute` enqueues the wrapper, so the
link is visible through `current` before any worker can run it. Before the hook existed,
`scheduleLink` assigned `current = schedule(...)` after the call returned. A zero-delay link could
start and schedule its successor before that assignment, and the scheduling thread then overwrote
`current` with the completed link — cancellation and `getDelay()` targeted the dead link while the
live successor waited in the delay queue. `scheduleLink` no longer assigns the return value, and a
rejected initial schedule clears the hook-installed wrapper instead of leaving `getDelay()` on a
link the queue never accepted. Owner: `PeriodicScheduler.decorateTask`,
`PeriodicChain.scheduleLink`.

**A chain's lifecycle is one 2-bit code, and its mode is the sign of the gap.**
`PeriodicChain` keeps `ACTIVE`, `TERMINATED`, `CANCELLED_NO_INTERRUPT` and
`CANCELLED_INTERRUPT` in one volatile `int` mutated by a `VarHandle` CAS, so `isDone()` is one
read, `isCancelled()` is a bit test, and `cancel()` needs no monitor: the cancellation and the
interrupt request publish together. The compensating cancel in `scheduleLink` reads the same code,
so a `cancel(true)` that raced a freshly queued link is never downgraded. `gapNanos` is positive
for a phase-anchored rate and negative for a completion-relative delay, which removes the separate
`rateMode` boolean; `scheduleNext` uses the sign to choose the formula. _Ruled out:_ a separate
atomic or lock for the cancel pair — three booleans plus a monitor was more state and more
acquisition for a transition that happens once per chain.

**Shutdown terminates every chain, immediately.** A chain waits for its next run as an ordinary
one-shot delayed task, which the JDK keeps queued at `shutdown()` (it only cancels true periodic
tasks) and then runs once after the full period. `shutdown()`/`shutdownNow()` therefore mark every
registered chain terminal, cancel its queued link and clear the registry: `isDone()` turns true at
the shutdown call, the command does not run again, and a chain object is not retained by a drained
queue. A run already in progress is allowed to finish; only the next link is cancelled. A
`closing` flag is set before the registry sweep and re-checked by `scheduleLink`, so a registration
that races shutdown either lands in the sweep or refuses to queue its first link; neither path can
leave a chain queued past the shutdown call.

**Control plane and data plane do not share a scheduler.** On the Worker, heartbeat emission
runs on a dedicated single-thread `workerControlScheduler`, while a separate single-thread
`workerSweepScheduler` runs the periodic window-eviction and registry-repair sweeps. Sharing one
pool let a long table sweep stall heartbeat emission and make Apps evict a healthy Worker from the
ring — the plane-level isolation already in place was defeated at the thread level.

**A maintenance tick is registered only when its collaborator exists.** The optional references
are resolved once when the configuration is constructed; absent L1 table, engine, `WorkerListener`,
or TopK means the corresponding `scheduleWithFixedDelay` call is never made (with `cleanUpMaintenance`
running whenever any of L1 table, engine, or `WorkerListener` is present, so abandoned half-received
snapshot assemblies in `WorkerListener.maintain()` are pruned even without a local cache), and a
present tick never re-tests the absence or unpacks a container handle on the scheduler thread. The
returned futures are kept and cancelled in `@PreDestroy`, so a host-supplied `hotKeyScheduler` that
outlives the context cannot keep running against a destroyed cache, reporter or sketch. The expelled drain is a
memory-protection pass, not an event stream: production calls `clear()` on each queue (no batch
list, no per-item copy), and only DEBUG drains a bounded sample for the summary line.

Each tick runs behind one guard that forwards a throwable to `ZetaExceptionHandler` — the single
failure sink every Zeta executor uses — instead of logging a private ERROR and swallowing it. The
guard exists for a substituted plain `ScheduledExecutorService`, whose JDK implementation cancels a
fixed-delay task after its first uncaught exception; on the shared `PeriodicScheduler` the chain's
own wrapper already reports there, so the guard never fires. A private catch happened to be the
only owner of the failure: the configured handler chain — the documented Micrometer/alerting hook —
never saw a maintenance failure, and an operator who registered a handler still had to grep for a
second log format to find it.

Owner: `PeriodicScheduler`, `ZetaSchedulingConfiguration`, `WorkerAutoConfiguration`.

**An Error ends its periodic chain; it does not reschedule it.** `PeriodicChain.run` rethrows a
`VirtualMachineError` after terminating the chain, and `shutdownNow` sets `closing`, drains the
executor and then terminates the chains so an interrupted link cannot register a successor behind
the drain. The failure this closes: after an `OutOfMemoryError` the chain kept its cadence and
failed identically on every run — a heartbeat that looked alive while serving nothing — and a link
interrupted by `shutdownNow` could enqueue one more run into a dead executor. Owner:
`PeriodicScheduler.PeriodicChain.run`, `shutdownNow`.

## Failure behaviour

**Expensive log arguments are built only when the line is enabled.** A call site whose arguments
cost real work (a `LongAdder.sum()` walk, a diagnostics string built from a frame) gates them on
`log.isDebugEnabled()`; otherwise a storm of failures that only produces DEBUG lines still pays the
work on every message. The line itself is plain SLF4J — no admission window owns the level.

**A static misconfiguration warns once; transient malformed input logs at DEBUG.** A node-id
collision is a deployment error that cannot heal without a restart, so one WARN plus the cumulative
counter is the actionable signal; repeating it on every inbound message would only be noise. A
malformed batch body is transient (a foreign or hostile peer) and repeats for every message under a
broken sender, so it logs at DEBUG — a single early occurrence must not silence the rest of the
process lifetime.

**There is no ack to attribute.** A frame is settled structurally: the uplink hands each frame to its
tag's handler inside one guard, counts it only when the handler returns, and on a handler exception
logs one WARN naming the tag and drops that frame. No `basicAck`/`basicNack` exists to be mistaken
for a processing failure, because the broker's ack and the Spring listener container that owned
channel recovery were removed with it. What the old rule protected is preserved: the plane's `run()`
is the only thing inside the catch, so a transport-level failure is never reported as a payload
failure and a frame whose body already ran is never counted as failed. Owner:
`GrpcWorkerServer.uplink`, `CacheSyncListener.onFrame`, `WorkerListener.onFrame`.

| Failure                             | Effect                                                                                                            | Recovery                                                                                                  |
| ----------------------------------- | ----------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------- |
| Stream down (App)                   | reports/sync frames fail or drop for that session, counted; reads unaffected                                      | reconnect backoff; next tide/write re-sends                                                               |
| Stream down (Worker)                | decisions dropped once a session queue saturates, counted; App state not rolled back                              | key converges through the App's entry hard TTL and local TopK signal; undelivered HOTs return their seats |
| Worker cluster below health gate    | cluster leases and cluster-only warm actions pause; local TopK KeepWarm and reporter counting continue            | next valid heartbeat and lease restore cluster actions                                                    |
| One Worker dead                     | its keys re-hash to survivors                                                                                     | ring rebuild from heartbeats                                                                              |
| Worker restarted                    | higher epoch accepted; old-epoch decisions skipped and dead leases pruned on probe/maintenance                    | next broadcasts refresh cluster leases                                                                    |
| Source failing (background refresh) | stale value leased (never shortened, 30 min cap)                                                                  | first successful refresh returns to normal                                                                |
| Source failing (synchronous read)   | the reader's cause is rethrown; a breaker-open load degrades to a hard-valid stale entry, else a miss             | the source recovers; the breaker closes and loads resume                                                  |
| L1 eviction / hard expiry           | next read reloads through SingleFlight                                                                            | normal                                                                                                    |
| Clock skew between nodes            | stamps merged on observe up to `clock-max-forward-drift-ms`; convergence bounded by skew + TTL                    | later writes / TTL                                                                                        |
| Send executor saturated             | message dropped, counter incremented                                                                              | peers converge by next write or TTL                                                                       |
| Worker key flood                    | idle window reclaimed first; rejected at `max-tracked-keys` when contended or when the sample finds none, counted | next scan admits (accelerated to the window length); single batches above threshold still promote         |

## Metrics

**Monotonic totals are counters; live or decaying values are `Gauge`.** A lifetime count (decisions
emitted, queue drops, sync failures, rejected checks) must carry counter semantics so Prometheus
applies `_total` and rate() works. A `Counter` is incremented at the event; a `FunctionCounter` reads
a total the component already keeps (the detector's eviction and rejection tallies, the HOT rejected
tally). A value that can move down — current
queue depth, in-flight batches, lease debt, clock skew, `zeta.topk.count` (decay-adjusted recent
traffic, not a lifetime count) — stays a gauge. Registering a monotonic total as a gauge gives
dashboards a flat line and breaks `rate()`. Owner: `ZetaMicrometerAutoConfiguration`,
`WorkerDetectionMetrics`.

An unstarted component reads as `0` on its counters and `-1` on the live gauges that deliberately
expose absence. A counter never returns `-1`, because a negative sample is not a valid counter
value.

**A gauge whose state object is a binder-created method reference must opt into a strong
reference.** Micrometer's `Gauge` holds its state object weakly by default. The queue-depth and
wheel-count suppliers are method references created in `WorkerDetectionMetrics.bindMeters` (from
`WorkerAutoConfiguration.workerDetectionMeterBinder`), and no field owns them; a young collection can
therefore clear the supplier and the gauge starts reading `NaN`. `bindMeters` registers
`zeta.worker.broadcast.hot.depth`, `zeta.worker.broadcast.cool.depth` and
`zeta.worker.cooling.scheduled` with `.strongReference(true)`. The captured dispatcher and wheels are
application-lifetime beans, so the strong reference extends nothing that would otherwise be
collectible. Without it, a queue-depth alert disappears exactly when the process is under memory
pressure and the backlog is most likely. Owner: `WorkerAutoConfiguration.workerDetectionMeterBinder`,
`WorkerDetectionMetrics.bindMeters`.

**Registration is completed after singleton creation, through the registered binder beans.** A
`MeterBinder` can be initialized during the early reporter/access-counter cycle, before the cache,
detector or reporter it reads exists; its `ObjectProvider` checks then register nothing and every
`zeta.*` series silently disappears. A late `SmartInitializingSingleton` resolves the
`hotKeyCaffeineMetrics` and `hotKeyCustomMetrics` beans by name and binds those instances again
after all singletons are ready; Micrometer returns the existing meter for an identical id, so a
successful early bind is harmless. The previous shape called the `@Bean` factory methods directly
(bypassing a user override under the same name) and skipped the re-bind whenever any `zeta.*` meter
already existed, so one early meter — `zeta.version.clock.skew` or `zeta.worker.alive` — silently
suppressed every late series. Owner: `ZetaMicrometerAutoConfiguration.zetaLateMetrics`.

**A per-rule total is a `LongAdder`, and its Micrometer meter is a `FunctionCounter` over that
adder.** `RuleBinding` holds four adders (`matches`, `promotions`, `cools`, `aborts`) directly; the
endpoint reads those adders, and the three meters (`matches`, `promotions`, `cools`) are registered
as function counters that read those adders on every scrape. A rule event is therefore one add, with
no meter handle to null-check and no second increment. A plain `Counter` would have forced the double
write and still could not be the total: its `count()` is a per-step delta on a step registry and a
permanent zero without a registry, so the endpoint could report zero matches while `aborts` was
non-zero and the `promotions == cools + aborted + active` invariant appeared broken. Owner:
`WorkerDetectionMetrics`, `RuleResolver`, `RuleBinding`.

**Every diagnostic surface renders keys through one redactor, and the redaction is keyed, not
hashed.** The Actuator endpoints return business keys by default because that is what an operator
correlates against a slow query or a support ticket; `zeta.monitor.redact-keys=true` swaps in a
process-local HMAC token (`k#9f2c1ab7d4e0(len=13)`) for a management plane that must not carry key
names. The failure the keyed digest prevents: an un-salted hash of a phone number, an email or a
numeric id is inverted by enumeration in seconds, so "redaction" built on `hash(key)` leaks the very
value it claims to hide while looking safe in review — and a per-call salt would defeat the only
thing the token is good for, correlating one key across two responses in the same process. The salt
is 256 random bits drawn once per process, so tokens are unguessable, stable for that process's
lifetime and meaningless after a restart. Owner: `KeyRedactor`, `ZetaEndpoint`, `RingEndpoint`,
`HotKeyEndpoint`.

## Class layout

**Internal seam types keep one interface and one implementation; single-implementation engines stay concrete.**
`HealthView` (`ClusterHealth`), `BackgroundRefresher` (`DefaultBackgroundRefresher`), `KeyReporter`
(`DefaultKeyReporter`), `WarmScheduler` (`KeepWarm`), `WarmRegistry` (`DefaultWarmRegistry`), and
`StampClock` (`MonotonicStampClock`) each pair an interface with one implementation in the same
feature package: the interface is the seam Spring's `ObjectProvider` / `@ConditionalOnMissingBean`
resolution and tests program against, while the implementation carries the state (`EntryDraft.ExpiryArithmetic`
also stays an interface to keep `EntryDraft` off `ZetaProperties`). By contrast, `ConsistentHashRing`,
`CircuitBreaker`, `EntryLifecycle`, and `SingleFlight` are non-final concrete classes with overridable
methods (retaining `@ConditionalOnMissingBean` replaceability and test subclassing): keeping
single-implementation interfaces duplicated every signature and Javadoc, and their `default` methods
were load-bearing traps (`SingleFlight.loadAsync` blocked the caller and batch `load` degenerated into
a serial loop). A helper with one call site is a private method, not a file. _Ruled out:_ folding the
manager into the ring (`RingManager` absorbed by `ConsistentHashRing` 2026-10) and the SRE adaptive
limiter (`SreRateLimiter`, 2026-10).

**The inbound-plane configuration is one abstract field base.** `ConsumerProperties` carries what
both listener planes share — enablement, the start-jitter bound, the ordered dispatcher's pending
budget and the jitter scheduler's pool size — so `CacheSyncProperties` and `WorkerListenerProperties`
cannot drift on those four knobs. It carries nothing about the wire: the transport owns frame
limits, per-session bounds and keep-alive, and a plane that grows a transport-specific field would
give the App two places to configure one bound. Owner: `ConsumerProperties`,
`ZetaClusterAutoConfiguration`.

**Published strategy SPIs stay interfaces.** `SyncPolicy` and `HotKeyHandler` are
documented in the README as caller-replaceable: the interface's default methods are the standard
actions (run the framework's admit/settle pipeline, prewarm on HOT and do nothing on COOL), and a
`SyncContext` and the default `HotKeyContext` are the framework-owned write paths; the
policy/handler is the published seam. The same applies to `SingleFlight`, `CacheLoader`, `TopK`,
`SyncHook`, `HotKeyListener` and the message records — each has a real second implementation (test
doubles, benchmark stubs or caller-supplied loaders).

**Small helpers live with their only caller.** The TTL-jitter arithmetic lives in `TtlPolicy`; a
helper with one call site is a method with a name, not a file.

**Proxy classification is one helper, not three parallel ones.** `ProxySupport` owns the nested-proxy
unwrap walk, the authoritative target class, the business-view choice and the plain/proxy tests.
`PlanResolver` (table and scan), the interceptor (dispatch and refresh target) and the warm loader
(reflective reload) each need two or more of those answers for the same invocation, and three
independent copies of "which object does a refresh invoke, and what class does `#root.targetClass`
name" only stay in agreement by accident: one copy that unwraps one layer further refreshes a
different object than the plan was built for, and a repository proxy silently loses the query chain
its caller applied. Owner: `ProxySupport`, `PlanResolver.PlanTable.of`,
`ZetaCacheInterceptor.resolveProxyPlan`.

**Wire framing and tenant isolation are separate, single-owner types.** `WireCodec` owns all binary
frame encoding/decoding and bounds checks, while `AppIsolationFilter` in `transport/` owns the
shared foreign-app predicate, drop counter, and DEBUG log line used by both `CacheSyncListener` and
`WorkerListener`. Keeping tenant isolation in one helper prevents the two listeners' foreign-app
checks from diverging.

**Admission stamps, not thread-local probes.** `circuitbreaker` binds a HALF_OPEN probe
reservation to the returned stamp; the caller settles exactly one of success/failure/abandoned
with it. This keeps batch loads (one thread, many keys) and nested cache calls from consuming
each other's probe quota. Probe credit is asymmetric and applied per episode — a failed recovery
episode multiplies the next quota by 0.8 (floor 0.25), a recovered one earns 1.1 up to 1.0 — so a
source whose episodes keep failing converges to single-probe episodes while a healthy one climbs
back to the full budget.

**Invalidation tombstones are bounded and versioned.** `EntryLifecycle` records the highest
invalidation version per key for a bounded retention (10k keys / 10 minutes by default,
`zeta.local.cache.tombstone-*`) plus a table-wide clear watermark. A fill at or below either is
dropped, closing the window where an absent entry lets a read-miss resurrect a value an
`INVALIDATE` just removed. The per-key boundary is inclusive, not strictly newer: even though
`MonotonicStampClock` embeds a 10-bit `nodeId` above the 12-bit sequence, two nodes under a 10-bit
node-id collision can still mint an equal stamp in the same millisecond, and an `INVALIDATE` at the
same version outranks a value write (`SyncType.priority()`), so a delayed same-version write after an
`INVALIDATE` must never re-install the removed value. The defaults outlive any realistic in-flight
read by orders of magnitude; the knobs exist so a mass-invalidation workload can trade guard window
for guard memory instead of letting the size cap start evicting recent tombstones.

**The ring is rebuilt, never patched.** `ConsistentHashRing` publishes a fresh `(hashes, nodes)` snapshot
through one `AtomicReference`; readers binary-search it and walk at most one full cycle looking
for a live node. A live-set change rebuilds; an unchanged set republishes nothing. The hash is the
pinned 64-bit FNV-1a mix folded to 32 bits (`Long.hashCode(Hashes.mix64(key))`) — changing it
reshuffles every key.

Owner: `circuitbreaker`, `EntryLifecycle`, `HealthView`, `ConsistentHashRing`,
`ReportFeedLoop`, `TtlPolicy`, `AppIsolationFilter`, `WireCodec`.

