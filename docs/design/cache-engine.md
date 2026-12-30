# L1 Cache Engine

[← Design Decisions Index](../design-decisions.md)

Caffeine L1 table mechanics, entry layout, TTL/expiry model, read/write/invalidation paths, and SingleFlight/CircuitBreaker load protection (`common/cache`).

## Contents

- [Cache table](#cache-table)
- [Entry model](#entry-model)
- [TTL model](#ttl-model)
- [Expiry and refresh](#expiry-and-refresh)
- [Read path](#read-path)
- [Write path](#write-path)
- [Invalidation](#invalidation)
- [Load protection](#load-protection)
  - [Reload guard and SingleFlight integration](#reload-guard-and-singleflight-integration)
  - [CircuitBreaker state machine and window](#circuitbreaker-state-machine-and-window)

## Cache table

**One table; a key is stored exactly as the caller wrote it.** The cache key is the business string
the caller passed — `users:42`, `app:v1:orders:9`, `home_banner` — and nothing rewrites it on the
way in or out. The facade, the annotation `key` expression, a `CacheLoader`, a `SyncEvent`, a
`HeatLease`, a `WorkerDecision` and a Worker detection rule all name that same string. `unsafe().entries()`
prints exactly what the caller passed, and an operator can grep a log line for the key an entry is
stored under.

**Why the key envelope was removed.** The shipped shape was a physical key
`<length>:<namespace>[<body>]`: the annotation layer required a `namespace`, the interceptor
encoded it, a programmatic caller built one through `Zeta.key`, and `decodeKey` took it apart
again. Three costs came with it and each was observable. The encode/decode pair was glue every
non-annotation caller had to learn and keep in step with the operator's YAML namespace names. The
annotation layer could not reverse a key at all unless the key expression was structurally
invertible — `selfWarmLoader` needed a per-method decoder, and a SpEL key like `"'u:' + #id"`
failed startup because no decoder could turn the text back into `#id`. And the encoding created two
key identities for one business fact: a `cache.get("1")` and an
`@ZetaCached(namespace = "users") get(1L)` addressed different entries, so an invalidation written
against one form silently missed the other until its TTL. A flat key has one identity and one
spelling, which is the property every plane in Zeta shares.

**What it costs.** The separator that used to be structural becomes a naming convention:
`clearPrefix("user")` sweeps `users:1` **and** `user_auth:1`, because `"user"` is a prefix of both,
and `EntryLifecycle` records a watermark that covers both families. A business that wants a
boundary must write one (`users:`). Type separation is gone as well: `Long 42` and `Integer 42`
produce the same `"42"` and therefore one entry, where the envelope's type tag used to keep them
apart. And the annotation layer loses its implicit default key: with no namespace to keep two
methods apart, an omitted `key` would make `find(Long id)` and `find(String id)` collide and serve
one method's value to the other as a `ClassCastException`, so `key` is mandatory (see [Annotation
attributes](annotations-and-warming.md#annotation-attributes)). What it does not change is the table: it stays single — one size bound, one sweep, one
`INVALIDATE_ALL` — so `zeta.cache.max-size` bounds the union. `clearAll(options)` is a
table flush; the engine's scoped clear (`HotKeyCache.clearPrefix`, reachable from
`Zeta.invalidatePrefix` and from an `INVALIDATE_PREFIX` received on the sync plane) sweeps one prefix and
broadcasts `INVALIDATE_PREFIX` instead of `INVALIDATE_ALL`. No annotation verb exposes an
all-entries form: it would need a facade method the three verbs deliberately do not have, and the
verb set stays the annotation API surface; a prefix clear names its scope explicitly
(`@ZetaInvalidate(clearPrefix = ...)`), so a table flush can never be reached by
accident.

**Scoped clears need a scoped watermark.** A full clear advances one table-wide stamp and every
pre-clear write loses to it; reusing that for a prefix clear would refuse in-flight fills of
_every_ prefix — the over-eviction the scope exists to prevent. `EntryLifecycle` therefore also
keeps a **single immutable watermark snapshot**: the table-wide clear stamp, the copy-on-write
`prefix -> clearStamp` map **and the highest live prefix stamp**, published by one volatile
reference. The table stamp and the prefix map must publish together: read as two independent
volatiles, a write could observe the new table stamp with the post-clear empty map (or the old
table stamp with an already-pruned map) and admit a stamp both watermarks refuse — a deleted key
re-entering L1. The max is what keeps the write path cheap once a prefix clear has aged past
the in-flight window: a write above it cannot match any live prefix, so one volatile read and one
long compare replace the walk. Only a version low enough to match a live prefix pays the short
`startsWith` walk. Flat prefixes nest — `"users:"` is a prefix of `"users:vip:"` — so this
wider-covers-narrower merge is ordinary behaviour now, not a defensive branch: clearing `"users:"`
after `"users:vip:"` has to protect both families, and a write under `users:vip:7` is refused by
whichever stamp is higher. The map stays honest about what is live: a stamp the table-wide watermark covers
is dropped on the way in and pruned when a clear advances past it (the guard tests the table-wide
watermark first, so such an entry can never match again), at the 64-entry cap the older entries
first shed the ones older than the tombstone TTL — except a stamp the recording call itself adds or
raises, which is that call's own in-flight window and whose wall clock may lag a peer's — and only
if the cap is still exceeded does the whole live set fold into the table-wide watermark at the
_highest_ stamp involved and the map reset: the raised global watermark keeps every evicted
prefix's protection, and refusing more, never less, stays the safe direction. The max is recomputed
from the surviving map on every prune and age-eviction (it gates only whether the walk runs, never
whether a write is refused), so a removed prefix does not force later writes through a walk that
cannot match; an empty map short-circuits the walk. The guard consults both levels, so the
effective watermark for a key is the higher of the table-wide stamp and the stamp of any prefix it
matches: a write has to outrank both to land. Neither the snapshot nor a per-prefix lookup is part
of the `EntryLifecycle` surface — `recordPrefixClear` and
`staleAgainstInvalidation` are the whole contract, which leaves the encoding of the watermarks free
to change.

**A clear combines a weakly consistent sweep with a post-write withdrawal.** The sweep removes what
the table's weakly consistent key-set iteration yields rather than taking a table-wide lock on every
write, and `clearNow` checks `recordClear` / `recordPrefixClear` first — returning without killing
newer flights or walking the table when a concurrent clear already covered its stamp (the broadcast
still goes out because peers have not seen this node's watermark). Because a write can pass its
in-lock watermark guard an instant before a clear records the watermark and land in a bin the sweep
already traversed, every write path — foreground/prewarm fill (`HotKeyCache.finishApplied`),
write-through apply, peer value apply (`SyncContext.writePeerValue`), and background refresh
settlement (`DefaultBackgroundRefresher.settleLoaded`) — calls `EntryLifecycle.discardIfCleared`
after the bin unlocks to withdraw that exact instance via conditional identity `remove(key, stored)`.
`discardIfCleared` checks only the lock-free table/prefix clear watermark snapshot (`watermarks`),
never the per-key tombstone table: every `recordInvalidation` runs inside that key's L1 bin lock and
is already serialized with the write's in-lock guard, so re-probing `invalidatedAt` after unlock
paid a second Caffeine lookup on every write and could misclassify a subsequent per-key invalidation
as a clear. The conditional removal can never delete a newer write that landed meanwhile, and the
read path never pays a watermark check on hits. Owner: `HotKeyCache.sweep`,
`EntryLifecycle.discardIfCleared`, `HotKeyCache.finishApplied`,
`DefaultBackgroundRefresher.settleLoaded`, `SyncContext.writePeerValue`.

**The write floor and the swept stamp are two watermarks, and the prefix fold only lifts the
floor.** A saturated prefix table (`MAX_PREFIX_WATERMARKS`) folds every prefix into one stamp at the
highest version involved. For write refusal that is a safe over-approximation: a few concurrent
refills are rejected and nothing resurrects. It is _not_ evidence that a table was walked, yet the
fold used to advance the same field every clear path deduplicates against, so the next genuine
`INVALIDATE_ALL` or prefix clear at or below the fold stamp was answered "already covered" and
skipped — its rows stayed in L1 until their hard deadline, forever for a permanent entry, with no
exception and no log line. `ClearWatermarks` therefore carries `writeFloorStamp` (ratchets up, may
be lifted by a fold) and `sweptTableStamp` (advances only when a sweep really runs); writes are
refused against the floor, while `clearStamp`, `isPrefixClearCovered` and the record/dedupe verdicts
read the swept stamp. Owner: `EntryLifecycle.recordClear`, `EntryLifecycle.recordPrefixClear`,
`EntryLifecycle.ClearWatermarks`, `SyncContext.isClearAlreadyCovered`.

**The sweep commits its count per key, and a failed sweep does not kill the drain.**
`SyncContext.sweep` reuses one outcome holder across the entire entry loop — one allocation
per sweep, not per key — and resets it before each key's mutation, because a contended
`computeIfPresent` can re-run that function against a different image and must not carry the
previous key's result into this key's count. It distinguishes a live removal (counted) from an
already-expired one (swept, its warm task cancelled, not counted), and one `liveResident` call per
attempt supplies both the guard and that distinction, so an entry the clock crosses mid-attempt
cannot be judged live and expired in the same pass. The deferred drain catches a `RuntimeException`
from the sweep, reports it through `ZetaErrorListener` (via `TaskErrors`), and continues with the next coalesced
marks: the watermarks are already recorded, so the anti-resurrection guard holds and the remaining
entries converge through their hard TTL; without the guard an unexpected sweep failure escaped on
the sweep executor and dropped the rest of that drain cycle. Owner: `SyncContext.sweep`,
`drainSweep`.

**The prefix is validated at the facade boundary, not inside the watermark table.** `Zeta.invalidatePrefix`
rejects a null, empty or blank prefix before the engine is called; the engine's own `clearPrefix`
therefore assumes a validated prefix (the facade is the only production caller). A null one would
otherwise degrade into the shared table-wide clear; an empty one matches every key while the
watermark table records nothing and the publisher drops the broadcast, so it is a full sweep with
no anti-resurrection guarantee; a blank one is recorded locally but dropped by every peer's wire
validation, leaving the two planes disagreeing about whether a clear happened.
Owner: `DefaultZeta.clearPrefix`, `HotKeyCache.clearPrefix`.

**Weight-based L1 eviction runs customizers before applying the `max-size` fallback.**
Fixed entry-count bounds (`zeta.cache.max-size`) cannot prevent heap exhaustion when cached values
vary by orders of magnitude in byte size, yet calling both `maximumSize` and `maximumWeight` on
Caffeine throws `IllegalStateException`. `ZetaCacheBuilder.maximumWeight(long, ToIntBiFunction<String,
Object>)` validates `maximumWeight >= 1`, forbids duplicate calls, rejects negative weights, and
marks the builder weighted. `ZetaAutoConfiguration.zetaCache` invokes all ordered
`ZetaCacheCustomizer` beans first and applies `typed.maximumSize(properties.getMaxSize())` only when
`!publicBuilder.isWeighted()`. When weighted, `ZetaMicrometerAutoConfiguration` registers
`zeta.cache.weight` and `ZetaEndpoint` adds `local.weightedSize` and `local.maximumWeight`.
Failure prevented: Caffeine startup failure from colliding size + weight configuration, and OOMs
from oversized heterogeneous cache values. Owner: `ZetaCacheBuilder`, `ZetaCacheCustomizer`,
`ZetaAutoConfiguration.zetaCache`.

Boundary: `HotKeyCache.table()`, `HotKeyCache.clearPrefix`, `KeyPattern.parse`,
`EntryLifecycle.recordPrefixClear`.

## Entry model

**Entries are immutable, built directly on value writes and derived copy-on-write without re-encoding.**
`CacheEntry` has no setters: direct value writes go through `EntryLifecycle.writeValue` (which
constructs via `CacheEntry.create`), and production copy-on-write edits (refresh settlement,
soft-close, retry-window close) go directly through `CacheEntry.withRefreshed` and
`CacheEntry.withSoftExpireAt`, copying the already-packed `int` TTL fields verbatim without
allocating an intermediate draft or decoding/re-encoding durations. The entry carries exactly what
the data plane owns: the value, its `dataVersion`, the caller's resolved hard/soft durations and the
two absolute deadlines. `EntryLifecycle` supplies the TTL arithmetic on value writes, and
collaborators that need the arithmetic take `TtlPolicy` from the lifecycle once at construction
(`TtlPolicy` is stateless), instead of reaching through `entryLifecycle.ttlPolicy()` on every call.

**No heat state on the entry.** A heat lease is a `HeatLease` in `HeatDirectory`, keyed by the
cache key; it never enters the L1 value. Storing a decision next to a value would make every
rewrite site carry heat metadata forward, and one missed copy would silently change what HOT or
COOL means. The separation costs one extra map lookup on the paths that need cluster heat
(prewarm, keep-warm, the decision handler); a plain read touches none of it. The 2.0 model removed
the per-entry `DecisionStamp`, the three-state code and the packed state bits; the entry is now six
fields, and no code path has to reconcile a state machine with a value.

**Packing is load-bearing.** Each TTL duration is one `int`: bit 31 selects seconds, bits [0, 31)
carry the magnitude. Values up to 2^31−1 ms (≈ 24.8 days) round-trip exactly; longer ones are
stored in whole seconds rounded **up**, so the decoded duration never falls below the request and
`encode(decode(x)) == encode(x)` — re-encoding decoded durations must not change the packed
fields. `Long.MAX_VALUE` (permanent) is a dedicated sentinel that
no real seconds encoding can collide with, and it is the _only_ permanent representation: every
hard duration reaching `CacheEntry.create` is resolved, so a `0` there is a caller bug the factory rejects
rather than a second spelling of "forever". Copy helpers (`withSoftExpireAt`, `withRefreshed`) carry the
packed `int` fields directly without decoding or re-encoding. The
absolute timestamps stay full `long`s and are the enforcement point — durations are nominal values
used when a fresh value re-arms the entry.

**The L1 write path is flat: no double closure, no result wrapper.** `HotKeyCache.applyWrite`,
`applyRefreshWrite` and `loadCacheEntry` resolve the validated `CacheEntry` up front and use a
single `caffeineCache.asMap().compute` with an inlined `writeRefused` guard; the write tail
(`finishApplied`) decides whether the post-image was installed by identity (`stored == written`) and
performs invalidation/renewal bookkeeping. `EntryMutations.applyChanged` remains for the sync peer
`REFRESH` apply, which needs the removed/replaced distinction; it no longer sits under every local
write as a second lambda layer wrapping a shared result array. The deferred non-transactional branch
of `put`/`putAll`/`refresh`/`invalidate` also calls `execute*` directly instead of allocating a
`TransactionSupport.run(false, …)` closure, because only the transactional path needs an
afterCommit registration. Owner: `HotKeyCache.applyWrite`, `HotKeyCache.applyRefreshWrite`,
`HotKeyCache.loadCacheEntry`, `HotKeyCache.put`, `TransactionSupport`.

**One atomic mutation primitive for the peer value path.** `EntryMutations.applyChanged` owns the
"judge the resident, rebuild or leave it, report the newly written entry" shape for the sync peer
`REFRESH` apply (`SyncContext.writePeerValue`), which needs the removed/replaced distinction. The
local write paths (`HotKeyCache.applyWrite`, `applyRefreshWrite`, `loadCacheEntry`) inline the same
judge-and-swap through a direct `ConcurrentMap.compute` and share the `finishApplied` post-image tail
(`stored == written` by identity), so an L1 write allocates neither `EntryMutations`' closure pair
nor a wrapper result record.

**The post-image is the only "did it apply?" answer.** Identity, not the data version, separates a
write that landed from one the guard refused: a refusal returns the resident instance it was handed,
and that instance may already carry the incoming stamp — two nodes minting the same stamp in one
millisecond after a node-id collision, or a tombstone recorded at exactly that stamp. Comparing
versions then read a refusal as an application, so the refused write dropped the key's in-flight
flight (the next miss re-ran the source instead of joining it), re-armed renewal for a value nobody
stored, and broadcast an invalidation for a write that never landed. Owner: `HotKeyCache.applyWrite`,
`HotKeyCache.loadCacheEntry`.

**An entry's identity is the entry.** `CacheEntry` keeps `Object`'s identity equality — no
`@EqualsAndHashCode` — because that is the semantics every call site already relies on: withdrawal is
`remove(key, stored)` conditional on the exact instance, and "did this compute change the resident?"
is a `==` against the post-image. Value equality was worse than unused. `ConcurrentHashMap.remove
(key, stored)` compares with `equals` **inside the bin lock**, so a concurrent replacement that
happened to carry the same version and deadlines — an unversioned write, or two nodes colliding on
one millisecond — compared true and the conditional removal deleted the newer write. When the fields
matched, Lombok's generated method went on to the value's own `equals`: arbitrary user code running
under an L1 bin lock, able to throw there and turn a cache mutation into a caller-visible failure.
`CacheSyncPublisher.BroadcastClaim` is a plain class for the same reason; `CacheEntry` now is too.
Owner: `CacheEntry`, `EntryLifecycle.discardIfCleared`, `SyncContext.writePeerValue`.

**`null` is never a cached value and never a cache hit.** No null sentinel, no negative caching,
`put(key, null)` throws, and a loader returning `null` writes no entry. Caching absence would
conflate "absent" with "not yet loaded", force every reader to distinguish two empties, and
interact badly with admission and versioning.

**Measured layout (`CacheEntry`).** Windows 11 (`10.0.29728`, `AMD64`), JDK `21.0.11+9-LTS-211` (HotSpot 64-bit, mixed mode, sharing; default VM flags aside from explicit oops mode), JOL 0.17 `ObjectLayoutAudit` over `benchmark/target/benchmarks.jar`:

| Mode                               | Instance Size (B) | Header (B) | Internal Gaps (B) | External Gap (B) | Key Offsets / Padding                                                                                          |
| ---------------------------------- | ----------------: | ---------: | ----------------: | ---------------: | -------------------------------------------------------------------------------------------------------------- |
| `-XX:+UseCompressedOops` (ref 4 B) |                48 |         12 |                 0 |                0 | `hardTtlMs@12(4), dataVersion@16(8), hardExpireAtMs@24(8), softExpireAtMs@32(8), softTtlMs@40(4), value@44(4)` |
| `-XX:-UseCompressedOops` (ref 8 B) |                56 |         12 |      4 (`44..48`) |                0 | `hardTtlMs@12(4), dataVersion@16(8), hardExpireAtMs@24(8), softExpireAtMs@32(8), softTtlMs@40(4), value@48(8)` |

Under compressed oops the entry packs flush to 48 B with zero wasted bytes; disabling compressed oops grows only `value` to 8 B, adding a 4 B alignment gap at `44..48` for a 56 B instance.

Owner: `CacheEntry`, `EntryMutations`, `EntryLifecycle`.

## TTL model

**Two tiers, one lifetime.** Every resident entry has exactly one hard and one soft declaration:

| Tier | Purpose                                                               |
| ---- | --------------------------------------------------------------------- |
| Hard | Caffeine eviction and the absolute bound: never served after it       |
| Soft | Stale-while-revalidate: after it a read may refresh behind the caller |

There is no second, heat-dependent row. `zeta.cache.hard-ttl` is the only global TTL knob; a
soft window exists only where a caller declares one through `@ZetaCached`, `@ZetaPut`,
`ZetaKeyPolicyConfigurer` or `PutPolicy`, or inherits it from a pattern contract. A HOT or COOL
decision never supplies a duration.

**One vocabulary, two sentinels, every layer.** `0` inherits the configured default; `-1` disables a
soft window; every positive declaration is trusted verbatim, `Long.MAX_VALUE` included, and means
"never expires". A hard TTL has no "off" state, so `-1` on a hard TTL is refused rather than folded
into "inherit": reading it as the default turned an author's explicit "off" into a lifetime nobody
declared, and the entry outlived the intent with no error anywhere. Every negative is rejected where
it was written: an annotation literal at plan time, an option record at construction, a property at
binding. A context-free expression is
folded by the same rule, not by its numeric sign: `softTtl = "-1L"` is the sentinel, while a fold
that clamped every negative to `0` turned it into "inherit" and silently re-armed the background
refresh the caller had disabled — the SpEL long suffix (`-1L`) bypassed the integer-literal path and
reached the clamp as a negative constant. Owner: `CachePlan.Ttl` (classification and folding),
`TtlPolicy` (resolution).

That single sentence replaced a shape in which the same number meant opposite things per layer.
`hard-ttl-ms: 0` was permanent in configuration while `hardTtl = "0"` meant "inherit" on an
annotation, and "disable the soft refresh" was an undocumented `-1` that the property layer
rejected outright. Two real defects came out of it. A method declaring `softTtl = "-1"` on a
deployment with a global `soft-ttl-ms` stored `0` as its soft baseline, and the (now removed)
promotion path read a stored `0` as "unset" and substituted the global value
(`stored > 0 ? stored : effectiveSoftTtlMs()`): the exact background refresh the caller had
switched off came back the moment the key became hot. And because the global soft default is itself
`0`, "disabled" and "never configured" were indistinguishable at every downstream ternary. The rule
makes each of those branches unnecessary rather than correct: nothing downstream resolves a
default, so nothing can resurrect a disabled window.

**Configuration resolves once, in its getter.** `ZetaCacheProperties` is the outermost declaration
layer: `resolvedHardTtlMs()` maps a non-positive or blank configured value to the built-in default
(`300_000`) and returns a duration every consumer can act on. That is the one place configuration
applies "0 means default"; every other layer resolves a _declaration_
(`TtlPolicy.resolveHardTtl` / `resolveSoftTtl`) and then passes the result down. There is no global
soft counterpart: an inheriting soft declaration resolves to the pattern contract and to disabled
(`0`) when the pattern declares none. Two owners of that reading — a field default and an
`effective*()` branch — could not tell an explicit `0` from an unset field, which is how a removed
global soft default used to resurrect a window nobody declared. Owner: `ZetaCacheProperties`,
`TtlPolicy`.

**The entry stores resolved durations only.** `CacheEntry` never holds an unresolved TTL: hard is
positive (`Long.MAX_VALUE` = permanent), soft is `0` (disabled) or positive (`Long.MAX_VALUE` =
never stale). `CacheEntry.create` rejects a non-positive hard duration and `CacheEntry`'s constructors
are `private`, so "0 = permanent" no longer exists inside L1 and "0 = unset" does not exist at all.
Every downstream consumer — `DefaultBackgroundRefresher`, the refresh
settlement, the keep-warm renewal — uses the stored value directly. This is what makes a disabled
soft window durable: inside the entry `0` is a decision, not a gap, and a consumer that substituted
a default would be changing the caller's contract. Owner: `CacheEntry`, `TtlPolicy`.

**`Long.MAX_VALUE` means permanent for a hard TTL, and disabled for a soft window.** Pure logical
expiry is expressed as a permanent hard TTL, which is a supported Caffeine `Expiry` value. The soft
window has no separate "never stale" state: `TtlPolicy.softExpireAt` already treated
`Long.MAX_VALUE` as an unarmed window, so `Ttl` and `CacheEntry.create`
normalize a declared soft `Long.MAX_VALUE` to `0` at their boundaries instead of letting
`hasSoftTtl()` and `evict` read a positive duration as an armed window. Both are ordinary
declarations now — an explicit value, not a side effect of writing `0`. Owner: `TtlPolicy`,
`Ttl`, `CacheEntry`.

**The saturation decision belongs to the clock sample, not the sum.** `TtlPolicy.expireAtFrom` clamps to
`Long.MAX_VALUE` only when the sample is already within the TTL of it
(`now > Long.MAX_VALUE - ttlMs`). The monotonic axis is not guaranteed non-negative — a test clock
or a negative-offset base hands out negative instants — and deciding on `now + ttlMs < 0` read an
ordinary future deadline as a wrap: at `now = -10_000` a 1 s TTL was clamped to `Long.MAX_VALUE`, so
the entry became permanent instead of expiring one second later, and no later declaration could undo
that for the life of the process. Every entry creation and refresh derives its deadlines through this
single rule instead of re-deriving it. Owner: `TtlPolicy.expireAtFrom`.

**A TTL must be representable before it reaches L1.** The packed entry stores a hard/soft duration
as a unit bit plus a 31-bit magnitude, so the largest finite duration is `2^31 - 1` seconds
(about 68 years). A value above that but below `Long.MAX_VALUE` is rejected at the option, annotation
and entry boundaries through `CacheEntry.requireResolvedHardTtl` / `requireEncodableTtl`; otherwise the
failure surfaced inside an L1 `compute` or a transaction's after-commit hook, after the business side
effect had already run. The annotation planner folds a constant TTL at bean creation and rejects the
out-of-range value there; a dynamic expression on `@ZetaPut` that evaluates out of range throws with
the attribute role and method instead of reaching L1 or degrading to the configured default;
`TtlDeclaration` validates a read plan's folded static lifetime, `PutPolicy` validates both in its
compact constructor, `Ttl` validates its resolved hard/soft pair in its compact constructor
so a direct construction cannot carry an unresolved or unencodable lifetime into a `CacheEntry`,
`WorkerIdentity` trims its node id and rejects a negative epoch at construction instead of on the
heartbeat or snapshot thread, and `CachePlan.Ttl` validates annotation literals and dynamic results
through one rule before entering L1 or a transaction. Owner:
`TtlDeclaration`, `PutPolicy`, `Ttl`, `WorkerIdentity`, `CachePlan.Ttl`, `CacheEntry`.

**An expiry deadline saturates; it never wraps.** `TtlPolicy.expireAtFrom` computes
`now + max(1, ttl + jitter)` and clamps to `Long.MAX_VALUE` when the jittered duration or the final
sum would overflow. `hardExpireAt` / `softExpireAt` are public arithmetic: the packed entry rejects
an unencodable finite duration at the entry boundary, but a direct caller
can still pass a `long` near the maximum. A plain addition of such a TTL and its positive jitter
wrapped negative, and every expiry predicate (`isLogicallyExpired`, `isSoftExpired`) reads a
negative deadline as already expired: the entry was born expired, so the very next read missed and
re-invoked the reader even though the write had succeeded. Saturation keeps the deadline in the
future, the only safe direction for a nominal TTL. Owner: `TtlPolicy.expireAtFrom`.

**A declaration is resolved before entry construction, never inside it.** `HotKeyCache.commitRead`
resolves the read's fill lifetime (the plan's static `TtlDeclaration`, else the key's pattern
`Ttl`, else the live global defaults) before `loadCacheEntry` builds the entry, and `new
PutPolicy(0, -1, false)` resolves both overrides through `TtlPolicy` before `applyWrite`. `CacheEntry.create`
rejects an unresolved `0` hard duration instead of reinterpreting it: the previous
"`0` = permanent" mapping meant a load that never set a hard TTL would never expire, and a caller
that passed a raw declaration by mistake got the opposite of the default. Owner:
`HotKeyCache.commitRead`, `applyWrite`, `loadCacheEntry`, `CacheEntry`.

**The caller's declaration is the only lifetime.** A load, a write and a refresh all mint the
entry's deadlines from the declaration they were given; a HOT or COOL decision changes only a lease
in `HeatDirectory`. Detection answers "which key is hot"; the caller owns "how stale may this data
be", and the framework cannot price that trade for every key family. Before 2.0 a per-namespace hot
TTL policy could extend a HOT entry's windows (the default `PRESERVE` did not, but the mechanism
and its declaration existed), which made the hottest keys the ones most likely to outlive their
declared bound. The 2.0 model deletes the mechanism rather than defaulting it off: a policy that
can extend a deadline is a second owner of the caller's freshness contract, and every rewrite site
that had to carry the old "normal baseline" forward was a place where that contract could be lost.
Owner: `TtlPolicy`, `HotKeyCache`, `DefaultBackgroundRefresher`.

**A pattern TTL contract governs implicit fills without freezing live global defaults.** `Ttl` holds a
pattern's resolved hard/soft baseline; `KeyPolicyRegistry` records it when
the pattern is declared through `ZetaKeyPolicyConfigurer` or `@ZetaCached(pattern = ...)`. An
implicit fill (read-through miss, cold prewarm, absent `refresh`, or cold peer `REFRESH`) constructs
entries under the pattern's declared or inherited contract instead of falling back to
`zeta.cache.hard-ttl`, while a partial `@ZetaCached` static declaration inherits any `0` side
from that contract (`TtlDeclaration.resolve(Ttl)`) before falling back to the global hard default
and a disabled soft window — without that inheritance, declaring `hardTtl = "2m"` alone on a read
dropped the pattern's configured soft window. Keep-warm re-arms the resident's own stored durations.
A pattern that declares no TTL inherits the nearest wider prefix's declared contract at freeze, and
any undeclared hard tier (`!FrozenEntry.hardDeclared`) resolves live against
`zeta.cache.hard-ttl` instead of pinning the startup global default in `FrozenSnapshot`, so runtime
updates to the global hard TTL apply to unmatched keys, loader-only patterns, and partially
declared patterns alike; an undeclared soft tier resolves to the pattern contract or disabled.
Owner: `Ttl`, `TtlDeclaration`,
`KeyPolicyStore`, `ZetaKeyPolicyConfigurer`. The shipped
shape published the contract from an annotation's `namespace` at plan time
(`NamespacePolicyRegistry.registerAnnotatedNamespace`) and carried a `dynamicTtl` refusal flag for
SpEL TTLs; moving ownership to the pattern table removes that second contract and gives every
implicit fill one explicit baseline.

**A value write re-declares the lifetime.** The caller's resolved TTLs become the entry's hard and
soft durations, and both windows re-arm from `now`. A new value has no older declaration to
preserve, and carrying the previous deadline forward would let a value outlive the lifetime its
owner just replaced — while ignoring a _shorter_ TTL would stop a caller from tightening a bound.
Owner: `EntryLifecycle.writeValue`, `HotKeyCache.put`, `HotKeyCache.executeRefreshNow`.

**Jitter only subtracts.** Every minted deadline is `now + ttl - offset`, with
`offset ∈ [0, ttl × ratio]`. The staggering that jitter exists for (no synchronized expiry across
instances) survives unchanged, while a declared `hardTtl = 5min` can no longer be observed as
5min15s. A symmetric offset made the declared bound a suggestion: the caller's ceiling was exceeded
by up to 5%. `zeta.cache.ttl-jitter=0` disables it. Owner: `TtlPolicy.jitterOffset`.

**A disabled soft TTL never triggers a stale branch.** The soft deadline carries its own sentinel:
`Long.MAX_VALUE` means "no window", every other value is compared as-is. There is no global soft
TTL default: a background refresh for an annotated read is a reflective call without the
invocation's transaction, security or MDC context, so a soft window exists only where the caller
declares one (`softTtl = "-1"` disables outright, a positive value opens it, `0` inherits the
pattern contract and stays disabled without one). Every path reaches the entry as a soft duration
of `0` — which every consumer reads as "off" rather than "unset" — and as a deadline of
`Long.MAX_VALUE`.

The sentinel cannot be a numeric boundary such as `0`. A deadline is an instant on the monotonic
axis, and that axis is not guaranteed positive (a negative-offset base, a test clock), so `0` is a
reachable instant twice over. Testing `softExpireAtMs <= now` alone read a disabled window as
already expired and armed a background refresh on _every_ hit — the load storm the setting exists to
prevent; excluding `<= 0` fixed that and disabled every window actually minted at or below zero — an
entry built with a 5 s soft TTL at `now = -10_000` never went stale, and the sync plane's soft-close
(which writes `now - 1`) produced a deadline the reader saw as "disabled" on any clock at or below
`1`. `Long.MAX_VALUE` is outside the range of any reachable instant, so it answers both questions
without a numeric judgment. The two spellings of "no window" — a disabled declaration and a
permanent one — collapse onto that one deadline, which is exactly what the freshness judgment wants:
neither ever expires. The disabled/permanent distinction survives where it is actually read —
`CacheEntry.softTtlMs` (`0` = disabled) feeds `DefaultBackgroundRefresher` (`CacheEntry.withRefreshed` + `TtlPolicy.softExpireAt`) and the keep-warm renewal inside the L1 bin lock, which read the entry's
stored duration directly rather than sampling it ahead of an async load (removing the risk of
applying an older entry's soft TTL to a newer resident and eliminating `Map<String, Long>` boxing on
batch soft refreshes).

Owner: `TtlPolicy` (pure arithmetic), `ZetaCacheProperties` (live configuration), `CachePlan.Ttl`,
`CacheEntry`, `KeepWarm`.

## Expiry and refresh

**Reads serve stale data and refresh behind them.** `StalePolicy.SOFT_REFRESH` (the default on
load-capable paths) serves the entry and arms one background refresh; a successful refresh
re-arms the soft window while the hard TTL stays the absolute bound. `REVALIDATE` blocks: the
reader runs on the calling thread and its value is returned, while the stale entry stays in L1
so a failed load can still serve it and the reload preserves the version identity. `RETURN`
serves as-is.

**Soft-expire dedup is a lock-free marker read.** Deciding whether a refresh is
already in flight is one `ConcurrentHashMap.containsKey`: presence is the state,
and the marker's identity is what makes the completion-time `remove(key, marker)`
ABA-safe. Only the read that actually arms a task takes a limiter permit and installs
the marker with `putIfAbsent`. The task is created outside the map, so a synchronous
executor cannot run its completion callback inside a map update. An earlier
`compute`-based design took the CHM bin lock and allocated a lambda on _every_
soft-expired hit while the refresh was in flight — precisely the slow-source
window in which the read path must stay cheap. A completed marker is removed by
its own task in the same `finally` that releases the permit; a read that observes
it in that window dedups and the next soft-expired read re-arms. There is no
separate `inFlight` bit to clear first: a marker that is already past its task
would otherwise send one more read through a permit acquisition it is guaranteed
to lose at `putIfAbsent`.

**Refresh housekeeping is not a caller read.** The refresh snapshot goes through
`Cache.policy().getIfPresentQuietly`: Caffeine's quiet probe skips the hit/miss counters,
honours physical expiry and keeps the node out of the read buffer, so the internal refresh path
cannot count a second hit for a soft-expired read, inflate the L1 hit rate, or make a maintenance
probe look like traffic to W-TinyLFU.

**One ticket is the whole refresh lifecycle.** `RefreshTicket` is simultaneously the `refreshes`
reservation token, the creation-time snapshot (`dataVersion`, hard expiry, and the entry's hard/soft
durations) and the `whenComplete` callback. Its identity is the
ABA guard for the completion-time removal, and the snapshot is the identity guard every settlement
path compares against. The same ticket serves a soft refresh and a hard renewal through one atomic
mode: `SOFT → (SETTLING_SOFT | HARD)`. A soft settlement claims `SOFT → SETTLING_SOFT` before it
writes back; `renewHard` claims `SOFT → HARD` before the load settles. Exactly one wins, so a
renewal can never be told "applied" by a soft write-back that does not re-arm the hard deadline.
The loser shares the ticket's future, which completes only after the soft write-back landed, and
reports `Skipped.SOFT_REFRESH`. That ordering is the contract: `KeepWarm` reschedules from the
resident inside that future's completion callback, and an already-completed refusal ran the
callback while `settleLoaded(loaded, false)` had not written back yet — `liveResident` still saw
the softly expired entry, `computeDelayMs` returned `-1`, and the key lost its renewal task for the
rest of the hard TTL, which is the stampede the scheduler exists to prevent.
The mode and the fixed from-soft flag share one int (`FLAG_HARD`, `FLAG_SETTLING`,
`FLAG_FROM_SOFT`), and the completion word holds `null | future | outcome`. A pure soft ticket never
allocates a future: `renewHard` installs one with a CAS and `complete(RenewOutcome)` publishes the
first terminal outcome with an atomic write-once CAS loop (`getVolatile` -> return immediately if
already a `RenewOutcome` -> `compareAndSet(this, current, outcome)`), completing any attached
`CompletableFuture` only when that CAS wins. Previously `complete` used `getAndSet` alongside a
separate `completeIfPending` helper that checked `getVolatile` and then called `getAndSet`: Lincheck
4.0 caught `completeIfPending(fallback)` reading `null`, yielding to a concurrent
`complete(SOFT_REFRESH)`, and then overwriting the published terminal outcome `SOFT_REFRESH` with
`Failed`, turning a committed soft refresh into a reported failure. Folding both into one write-once
CAS loop (and removing `completeIfPending`) guarantees the first terminal outcome stays immutable
for every later reader and upgrade. Earlier still, the ticket used a `volatile boolean hardRequested`: a soft settlement
could read `false`, a renewal could set it `true` and receive the shared future, and the soft
write-back then completed that future as applied — while the hard deadline was never extended. The
key expired at its original deadline even though the renewal reported success. Owner:
`DefaultBackgroundRefresher.RefreshTicket`, `KeepWarm.fire`.

**A settlement replaces a resident; it never creates one.** A ticket is reserved only while the
resident is live, so its snapshot (`dataVersion`, hard deadline) always describes an entry that
existed when the refresh was requested. A key evicted or invalidated before the write-back has no
resident left, and a settlement that rebuilt one would resurrect a value Caffeine had already
dropped for capacity — with a fresh full hard window the caller never granted. A ticket for an
already absent or hard-expired resident is therefore refused before the permit is taken: its
settlement could only answer `ABSENT_OR_EXPIRED` or `NEWER_VALUE`, so a permit and a source query
would be spent on a write that is mathematically impossible. The same snapshot orders the
completion checks: a tombstone outranks the value, a newer resident outranks an older load, and a
soft settlement gives up on a resident whose hard deadline has passed, because a soft refresh does
not re-arm that deadline and the write-back would store an entry the next maintenance pass evicts
and the next read treats as absent. A hard renewal applies to any remaining resident — including
one that crossed its hard deadline while the load ran — because the ticket only exists if the
entry was live when the renewal was requested, and re-arming both windows is the natural
expiry-and-reload the caller paid for one source query earlier. Production L1 expiry is aligned with
`hardExpireAtMs`, so that crossing is not "a remaining resident" at write-back time: Caffeine hands
the compute an `entry == null` and the loaded value was dropped, which also stopped the keep-warm
chain that reschedules from the settled resident. The ticket's own snapshot closes it: a hard
renewal rebuilds the entry from the snapshot when, and only when, that snapshot has itself become
hard-expired — the one state that proves the resident left by its deadline rather than by capacity
eviction, since a settlement still never revives a value the table dropped for space. Owner:
`DefaultBackgroundRefresher.RefreshTicket.settleLoaded`. Before this shape one check
(`entry == null || logically expired`) treated soft and hard alike: a hard renewal that straddled
the deadline discarded the value it had just loaded, exactly when a slow source most needs the
renewal, so every following read fell through to the source, while a soft refresh _rebuilt_ an
evicted entry and reset the full hard TTL, extending a bound the caller had declared absolute.
Owner: `DefaultBackgroundRefresher.dispatchTicket`,
`DefaultBackgroundRefresher.RefreshTicket.settleLoaded`.

**A failed or empty refresh closes the retry window and never extends a deadline.** The entry
keeps serving until the hard TTL its owner declared; what the settlement removes is the reason to
retry, by moving the soft deadline up to that hard deadline. The guard is the resident's **identity**
against the entry the ticket sampled: any write, eviction, peer soft close or replacement installs a
different `CacheEntry`, and a ticket that lost its resident has no window left to close. A version
comparison cannot answer that question. A peer `REFRESH` that degraded to a soft close records its
invalidation tombstone at a version _above_ the resident's while deliberately keeping the resident, so
a `staleAgainstInvalidation(key, ticketVersion)` test was true on every attempt: the close never
happened, the soft deadline stayed in the past, every read started another soft refresh, and every one
of them went back to the failing source for the whole tombstone window — a self-sustaining load storm
produced by the very degradation meant to bound it. Identity closes it: the ticket either still owns
the exact entry (close the window) or the key has moved on (leave it alone). Without the close, every
read re-arms the failing source for the rest of the hard window — a retry loop that looks like a load
storm, not like degradation. With it, the next explicit write or the hard expiry is the recovery
point, and "bounded staleness" is a property of the declared TTL rather than of a lease the framework
invented. Owner: `DefaultBackgroundRefresher.RefreshTicket.closeRetryWindowIfSoft`.

**A refresh re-declares the lifetime from the resident's own durations.** `refresh` / `refreshAll`
use the resident's stored hard/soft durations and fall back to the configured defaults only for an
absent or hard-expired key; the incoming value is new, so its deadlines are minted from that
declaration. A background (soft) refresh re-arms only the soft window, leaving the caller's hard
bound absolute. The version is allocated before the resident probe and the load, so a concurrent
write is either visible to the probe or holds a newer stamp and refuses the refresh. A
`CacheLoader` refresh uses `reload` and `isCacheable`, so an after-commit or scheduler refresh
cannot resume caller-bound state and a declined value never enters L1. The resident probe is also
repeated **inside the write's bin lock**: sampling TTLs only before the blocking load chose the
global 5-minute default for an absent key, and a resident installed during that I/O with a short
declared TTL was then overwritten with the default, outliving the bound its owner declared. The
pre-load sample is now just a fallback for a key with no live resident at write time. Owner:
`HotKeyCache.executeRefreshNow`, `HotKeyCache.applyRefreshWrite`, `EntryLifecycle.writeValue`.

## Read path

**One clock sample, one L1 lookup per read.** `get` → `readThrough` (a hit) or `loadAndCache`
(a miss):

1. `Cache.getIfPresent`; if present, judge hard expiry against a single `now`. A hard-expired entry
   is removed under the identity guard and the read becomes a miss.
2. On a hit: serve, or — when the soft window has passed — either block on a reload
   (`REVALIDATE`) or arm one background refresh (`SOFT_REFRESH`) and serve the stale value. There
   is no state machine to reconcile on this path. The access is recorded only when the read
   actually serves (see _One access record per served read_ below).
3. On a miss: `SingleFlight.load` runs the reader once per key and returns a `LoaderOutcome`.
4. The load leader stamps, admits and stores inside its `leaderCommit`, before the shared future
   completes; every caller then records its own access and returns the value.

**One loader abstraction, adapted only when a read needs it.** `HotKeyCache` exposes the
supplier and loader entry points, and adapts a plain supplier through `CacheLoader.supplying` inside
`toLoader` only when a miss or soft refresh actually needs a source, so a plain hit allocates
neither an adapter nor a closure. This removes the `reader`/`loader`/`loaderKey` branch split while
keeping the common hit path allocation-free. The failure this prevents: the reader and loader shapes
had to be kept in lockstep for `reload`/`isCacheable`, and a divergence would serve or store from
the wrong source. The `Supplier` overloads of `Zeta` and `HeatContext` share the one public
adapter, so callers writing a zero-argument read or refresh and the facade overloads produce the
same engine path and admission. Owner: `CacheLoader.supplying`, `HotKeyCache.toLoader`.

**Hard-expiry eviction returns only a live entry.** `EntryLifecycle.evictIfExpired` judges
the caller's snapshot and, when a concurrent write replaced it inside the same compute, judges the
replacement against the same `now`: the method returns `null` or an entry that is not logically
expired. Without that second judgment a peek or a degraded stale serve could hand back the
replacement after its own hard deadline — the hard TTL contract belongs to the resident entry, not
to the snapshot the caller happened to read, and a stale reference must not exempt its successor.
Callers therefore never re-check the returned reference for expiry. Owner:
`EntryLifecycle`, `HotKeyCache`.

**Internal probes are stats- and policy-quiet.** `confirmSoftRefreshEntry`'s residency confirmation
and `serveStaleEntry`'s stale probe are maintenance, not caller reads. They use
`Cache.policy().getIfPresentQuietly`, so they neither increment `cache.gets` nor feed Caffeine's read
buffer and W-TinyLFU. `Cache.getIfPresent` does both; `asMap().get` is only stats-quiet — it still
records the node in the read buffer. A diagnostics scrape that used `getIfPresent` inflated the hit
count and made maintenance reads look like traffic to the eviction policy. Owner: `EntryView`,
`HotKeyCache`, `KeepWarm`, `DefaultBackgroundRefresher`, `VersionGuard`.

**The single-key and batch paths share the stale-policy decision.** Both probe once, judge hard
expiry against one `now`, and translate the verdict of the single exhaustive `decideHit` switch
(`HitDecision`: `MISS`, `SERVE`, `SERVE_AND_ARM`): `RETURN` serves, `REVALIDATE` reloads on the
calling thread, and `SOFT_REFRESH` serves while `shouldArmSoftRefresh` arms one background refresh.
A new policy value fails compilation at that switch instead of silently falling between separate
serve and arm predicates. A soft-expired batch hit reuses the same confirmation helper
(`confirmSoftRefreshEntry`), so the two paths cannot disagree on when a hit is a hit. The
hard-expiry eviction is identity-guarded and never touches the dedup flight: expiry is not a
mutation.

**The hit path arms a refresh without a second L1 read in the common case.** The soft-expiry test
is a comparison on the entry the caller already holds, and it is false for the overwhelming
majority of hits, so arming gates on it first; only a genuinely soft-expired hit confirms
residency. A plain hit therefore pays exactly one table lookup.

**The batch slow branch confirms residency before arming.** A batch enters the slow branch for any
soft-expired hit, so the refresh must re-check that the resident still exists and is still stale:
the arm path re-reads it through the quiet probe and re-tests the deadline on that post-eviction
snapshot, because a concurrent invalidate or a peer soft-close can change the answer between the
probe and the arming. A fresh entry returns before this point, so the common batch hit allocates no
refresh state or closure.

**Only the load leader commits to L1.** A merged load hands the same value to every waiter, so N
waiters writing it meant N `compute` calls serialising on one Caffeine bin to produce an identical
entry — the guard then refused all but the first as "resident at least as new". `SingleFlight.load`
therefore takes the caller's store as a `leaderCommit` callback and runs it on the leader's thread
_inside_ the load. The role is implicit: only the elected leader reaches the callback, so no ticket
type, no `isFollower`/`isCurrent` pair and no post-commit `remove(key, ticket)` are needed.

Outside a transaction the commit still runs before the shared future completes, so a woken follower
cannot observe an empty L1 and start a second load. Inside a transaction a caller-affine load is
isolated: the reader still runs on the calling thread, but no flight is published and no L1 store
is registered. A caller-affine loader can read the transaction's own uncommitted writes, so a
follower that joined its flight would observe a value that may still roll back; deferring only the
store still leaked that value through the completed future, and the pre-read stamp cannot be
ordered against the same transaction's deferred invalidations without letting a stale fill outrank
a concurrent write. The transactional call gets its value; a later committed read warms L1. A
non-caller-affine reader runs on the load executor, outside the transaction, so its value is
committed data and its store may run inline. Owner: `HotKeyCache.loadAndCache`,
`SingleFlight.loadIsolated`.

**Six load outcomes, never conflated; `ZetaSuppressedException` exposes only the three suppression
causes.** `LOADED`, `SOURCE_EMPTY`, `FAILED`, `SUPPRESSED_BREAKER`, `SUPPRESSED_TIMEOUT`,
`SUPPRESSED_EXECUTOR`. The dedup layer never throws; `HotKeyCache.resolveLoaded` /
`resolveSuppressed` / `resolveFailed` alone turn a status into a value or an exception. Collapsing
them was a real bug: six `Optional.empty()` shapes flowed through one type, so a transient
suppression and a real failure resolved identically. At the public boundary `ZetaSuppressedException`
exposes `key()` and `reason()` over the closed three-value `ZetaSuppressedException.Reason` enum
(`BREAKER_OPEN`, `TIMEOUT`, `SATURATED`), never an internal `LoadStatus` / `getStatus()`
over all load outcomes — `LOADED`, `SOURCE_EMPTY`, and `FAILED` are never thrown as suppressions,
so exposing them forced dead `switch` branches in every caller. Owner: `ZetaSuppressedException`,
`ZetaSuppressedException.Reason`, `HotKeyCache.resolveLoaded`, `resolveSuppressed`.

**Stale-first beats fail-fast, and a suppression is never a miss.** `SOURCE_EMPTY` (the reader
returned `null`) is the one outcome that is a genuine miss. Every `SUPPRESSED_*` outcome means the
reader never ran: it first tries a hard-valid stale fallback — trusting the suppression verdict
without probing the breaker a second time, so a recovery between admission and resolution cannot
turn a degradable suppression into an exception — and throws `ZetaSuppressedException` when nothing
is servable. `FAILED` rethrows its cause, except that an open breaker first tries the same stale
entry and serves it when hard-valid; with nothing servable the original failure propagates. A
hard-expired entry is never served as stale and is evicted on the spot, dedup slot included — the
fallback is the one path that inspects the entry with no reader behind it, so it is also the natural
cleanup point. Falling through to `null` made an outage indistinguishable from `SOURCE_EMPTY`, so an
upstream could read a source failure as "record absent" (a 404) instead of an error. A batch applies
the same contract per key and rethrows the first failure after processing the rest. There is no
per-call switch: a caller that wants an empty answer reads a key whose loader returns `null`, not
one whose source was suppressed or failed.

**A batch closes before it throws.** `getAll` processes every key first and rethrows the first
failure with the rest attached as suppressed (an identical throwable is never attached twice).
Throwing mid-batch would strand the followers that joined this leader's load, leaving every one
of them with a value this node never wrote.

**A null reader is an engine-level cache-only read on both engine paths.** The single-key engine read already
accepted a null reader as "serve L1 and the breaker-open stale fallback, load nothing"; the batch
path now applies the same rule instead of building `k -> reader.apply(k)` and failing with an NPE
on a soft-expired hit or a miss. The facade still rejects a null reader at its own boundary; this
is the engine's internal contract, kept symmetric so a direct `HotKeyCache` caller cannot observe a
different answer from the two forms. Unlike the public fresh-only `lookup`, this internal path
still serves soft-expired entries and breaker stale fallbacks and feeds the load branch; it is a
degenerate source, not the cache-aside request verb. Owner: `HotKeyCache.serveHit`, `getAll`,
`loadAndCache`.

**`Error` always propagates, and an interrupted load fails the read.** A fatal `Error` is never
swallowable, and an `InterruptedException` is never degraded to `null` (which would answer "no such
key" for a source that never finished answering — the same confusion `ZetaSuppressedException`
exists to prevent). It follows the same path as any other failure in `resolveFailed`: serve a
hard-valid stale entry when the shard breaker is `OPEN`, otherwise rethrow unchecked causes or wrap
checked causes (including `InterruptedException`) in `CompletionException`. Only the thread that
observed the interrupt restores the flag (`SingleFlight` re-interrupts its own loading thread);
followers and pool threads that merely observe the settled failure stay clean so one interrupted
reader cannot poison N unrelated business threads. Owner: `HotKeyCache.resolveFailed`,
`SingleFlight`.

**A read resolves its fill lifetime once, never per hit.** `GetPolicy` carries no TTL; a plain hit
never resolves a lifetime, and a fill (a miss, a batch fill, or a soft-expired entry whose refresh
needs a new lifetime) resolves the plan's static `TtlDeclaration`, then the key's pattern
`Ttl`, then the live global defaults in `HotKeyCache.commitRead` before building the entry.
There is no lazy per-call TTL supplier to evaluate on any path.

**Batch reads resolve fill lifetimes once per loaded key**, take one clock sample, and submit all misses to
`SingleFlight` in one pass. Keys with no value are omitted from the result map (missing key =
miss). Admission still applies per value.

**Hit/miss statistics are request-level.** A key served from L1 without invoking the reader is
a hit; a key that reaches the loader is a miss. Raw Caffeine counters are available through
`zeta.cache.*` Micrometer meters (and `/actuator/zeta` `local.cache*` fields), not raw table hits.

**One access record per served read.** The access is recorded wherever the value is actually served:
a cache hit in `serveHit` (shared by `readThrough`, `getAll`, `getIfFresh`, and `lookupAll`),
the completed load in `resolveLoaded`, and the degraded stale serve in `serveStaleEntry`. A read
whose entry expired mid-flight is a miss that happened to be fast, not a hit that returned
nothing: the batch path counts the miss and the reload records the hit once. The stale-serve record
keeps the hot-key signal alive through an outage window — a key hot enough to be read throughout
the outage must not stop looking hot exactly when the Worker needs to know.

**Batch reads dedup their keys.** A repeated key is probed, counted and loaded once, so one
logical read cannot be counted twice or start a second load for a key already in flight.

Owner: `HotKeyCache` (`serveHit`, `decideHit`, `shouldArmSoftRefresh`, `readThrough`, `getAll`,
`loadAndCache`, `resolveLoaded`, `resolveSuppressed`, `resolveFailed`, `serveStaleEntry`),
`SingleFlight`.

**`CacheLoader.isCacheable` receives the key.** The value-only signature made a per-key admission
rule inexpressible ("never store a page-size-one result", "only this node's tenant partition") and
pointed callers at the annotation's `unless` instead, which cannot exist on a programmatic load. The
key cost nothing: every call site — the read path, the warm path, the peer REFRESH, the keep-warm
renewal — already held the key it had just loaded with. The factory predicates follow as
`BiPredicate<? super K, ? super V>`, and the three-argument `reloading` no longer accepts a
`@Nullable` predicate: the two-argument form already means "admit everything", so the null branch was
a second spelling of one rule. Owner: `CacheLoader`, `HotKeyCache`, `SyncContext`,
`DefaultKeyPolicyRegistry`.

**`BatchCacheLoader` is the single batch read SPI.** Replacing the former four batch verb families
(`getAll`, `getAllLoaded`, `getAllBatch`, `getAllBatchLoaded`) with one
`getAll(Collection, BatchCacheLoader, GetPolicy)` closes both miss-path N+1 and soft-refresh N+1
(`BatchCacheLoader.reloadBatch(Set)`), while keeping admission (`isCacheable(K, V)`) and plain-lambda
ergonomics on one unified `HotKeyCache.getAll` path. Owner: `BatchCacheLoader`, `HotKeyCache.getAll`,
`DefaultZeta.getAll`.

**`HotKeyCache.getIfFresh(key, report)` carries the caller's flag.** The loader-free fast path
recorded the access as `recordHit(key, true)` unconditionally, so `@ZetaCached(report = false)` was a
dead declaration on the fastest path: a hit never reached the policy the flag lives in, and the
method kept feeding the Worker detection plane it had opted out of. The flag now travels in, and a
plain probe passes `true` (the engine default). Owner: `HotKeyCache.getIfFresh`,
`ZetaCacheInterceptor.read`.

## Write path

**Bump before mutate.** `put(key, value)` is cluster-synced by default (`PutPolicy.defaults()`
sets `sync = true`): there is no business writer inside Zeta, so "mutate the source, then update the
cache" is the caller's orchestration. A synced put allocates a stamp, applies locally, then
broadcasts a value-less `INVALIDATE` (`INVALIDATE_BATCH` for `putAll`); peers drop their copy at
that version and reload through their own loader on the next read. `PutPolicy.localOnly()` (or
`withSync(false)`) skips the broadcast for a local-only write.

**Transaction-aware by default.** Inside an active transaction the write or evict waits for
commit, and a rollback drops it. `InvalidatePolicy.immediate()` is the escape hatch that
runs the removal on the calling thread (the `@ZetaInvalidate(beforeInvocation = true)` contract).
A task that runs inside `afterCommit` must not defer again: Spring snapshots its synchronization
list before invoking the callbacks, so a callback registered from inside one is never visited and
disappears without an error. `TransactionSupport` therefore records the synchronization whose
callback this thread is executing and runs nested writes and invalidations inline while that
synchronization is still the thread's own. Recording the instance — not a per-thread depth counter —
is what lets a `REQUIRES_NEW` call from inside the callback defer again: the nested transaction
suspends this synchronization list and installs its own, so the recorded instance is no longer part
of it. With a depth counter the nested transaction inherited "inside afterCommit", ran its cache
write on the caller's thread before it committed, and a rollback left that write applied with no
source of truth. The discriminator is only ever the list: the recorded synchronization must still be **in** the
current thread's list. That single rule covers all four phases a callback can observe. Inside its own
`afterCommit` the list contains it. Inside a nested `REQUIRES_NEW` the list is replaced (or, with
`SYNCHRONIZATION_NEVER`, absent) and does not contain it, so deferral resumes and the read side
isolates again. Inside its own `afterCompletion` Spring has already cleared the list, so the answer is
"not this transaction" and the read side treats whatever is in scope as live — the conservative
direction, since a hook there can only be running inside a transaction it started. Resolving the
cleared list the other way — treating any missing list as the current callback's transaction, which a
per-phase flag has to do to let a nested `SYNCHRONIZATION_NEVER` transaction answer correctly in
`afterCommit` — let that nested transaction inherit the committed transaction's answers, so it shared
uncommitted rows with followers and stored them in L1. Owner:
`TransactionSupport.isInOwnCallbackWork`. A callback registered by a different synchronization's
`afterCommit` callback is likewise absent from that snapshot; its own `afterCompletion` runs it when
the transaction committed, instead of discarding it. The failure this closes is a committed write
whose cache update is silently dropped, leaving L1 stale until its hard TTL; the previous shape
checked only `isSynchronizationActive()` and lost both the nested task and the listener's task.

**spring-tx is optional, and the write path cannot depend on it.** `spring-tx` is declared
`optional` because a gateway or a plain HTTP/Redis service joins no transaction, yet every deployment
runs the L1 write path. Every `org.springframework.transaction.*` reference therefore lives in one
private bridge that is instantiated only after the package is proven present; without it the policy
degrades to "run inline, never isolate". Previously the references sat in the public class, so the
first `put`, `invalidate`, `clear` or caller-runs load on such an application threw
`NoClassDefFoundError` — the library failed at exactly the call it exists to serve. The probe is a
`Class.forName(name, false, ownLoader)` inside a `catch (ClassNotFoundException | LinkageError)`: a
partially resolvable spring-tx (a broken jar, a shaded copy without its dependencies) must degrade
like an absent one instead of failing the first cache write. `SpringTxBridge` keeps
`ConcurrentHashMap<Thread, Object>` (guarded by the `activeCallbacks` volatile counter so the
common non-callback path skips the map entirely without allocating a `ThreadLocalMap` entry) and
isolates every `org.springframework.transaction.*` reference inside the bridge class to preserve
optional `spring-tx` linkage. Owner: `TransactionSupport`,
`TransactionSupport.SpringTxBridge`.

**A synchronization is not a transaction.** `isSynchronizationActive()` alone is also true for the
empty transaction status Spring creates when `SUPPORTS`, `NOT_SUPPORTED` or `NEVER` runs without an
outer transaction under the default `SYNCHRONIZATION_ALWAYS` policy, while the data source is in
auto-commit. Deferring on that flag moved a cache write, eviction or clear to an `afterCommit` a
rollback never reaches, so a method that threw after its SQL had committed left L1 serving the old
value for the whole hard TTL; on the read side the same false positive made every caller-affine miss
look uncommitted, so the load was isolated and the key never entered L1. Deferral now also requires
`isActualTransactionActive()`, and the read-side question became its own predicate,
`isReadWriteTransactionActive()`, which deliberately does **not** require a synchronization: with
`SYNCHRONIZATION_NEVER` a real transaction has none, and a reader on that thread still observes the
transaction's own uncommitted writes. Both keep the after-commit guard, because
`isActualTransactionActive()` stays true until `cleanupAfterCompletion`, after the callbacks have
run. Owner: `TransactionSupport`, `HotKeyCache.loadAndCache`.

A cache write issued from a _different_ synchronization's `afterCompletion(STATUS_COMMITTED)` is
still too late: Spring snapshots the callback list before invoking it, and the synchronization
registered there is never visited. Such a hook must run its operation immediately
(`InvalidatePolicy.immediate()`) or after the transaction has fully completed. Owner:
`TransactionSupport`.

**Batch writes share one policy, one transaction boundary and one version block per chunk.**
`putAll` copies the validated entries into an insertion-ordered snapshot while checking keys and
values under the shared `PutPolicy` (already validated at construction), and delegates that snapshot
to `HotKeyCache.putAll`. Copying closes the race where a concurrent mutation of the caller's map
injects an unchecked key or value between the validation pass and the engine's traversal. Option and
validation precede the empty-map short-circuit: an invalid TTL fails even
when there is nothing to write. When the store is deferred, the engine freezes the map and
reserves one contiguous stamp block per chunk before applying each row through the shared write tail.
A concurrent single write is ordered against the whole block — older than every chunk stamp or newer
than every one — instead of landing between two keys of the same intended batch. The batch is
deliberately **not atomic**: a failure after some applies leaves those keys written, and a synced
batch sends one `INVALIDATE_BATCH` frame per chunk because the wire carries no business payload. The
previous shape was a caller loop of `put`: N independent stamp allocations and N afterCommit
registrations, with a concurrent write free to interleave between keys. Owner: `DefaultZeta.putAll`,
`HotKeyCache.putAll`.

**Permanent entries can be cluster-synced because sync writes broadcast invalidations, not values.**
`PutPolicy.permanent().withSync(true)` and `@ZetaPut(hardTtl = "permanent", sync = true)` are
legal: peers receive a value-less `INVALIDATE` (or `INVALIDATE_BATCH`) and drop their entry,
resolving lifetimes from their own declaration on the next load. Previously, synced writes carried or
pinned values on peers, so `PutPolicy.requireSyncable` and `HotKeyCache.resolveSyncableHardTtl`
rejected permanent hard TTLs (including `hardTtlMs = 0` when the global default was permanent) to
keep peers from pinning stale data forever; with value-carrying `PUT` removed, no peer can receive a
permanent entry over the wire, so that prohibition is retired. `refreshAll` resolves its shared
`RefreshPolicy` once (`defaults()` by default, `synced()` when broadcasting) and snapshots valid keys
and loaders before dispatch. Owner: `PutPolicy`, `DefaultZeta`, `HotKeyCache.put`,
`HotKeyCache.executePutAll`.

**`refresh` allocates the stamp before loading.** A concurrent synced write during the load
therefore holds the newer stamp and this refresh's apply is skipped instead of regressing it. A
`null` loader result skips the refresh entirely — a refresh that learned nothing must not evict
the value it was asked to renew.

**A refused write neither lands, nor broadcasts, nor retires dedup.** The write apply runs behind
`writeRefused` — the tombstone barrier plus the expiry-aware resident guard (see [Version
comparison](sync-and-versioning.md#version-comparison)) — and the peer `INVALIDATE` (or `INVALIDATE_BATCH`) fires only when
the write tail observes a changed post-image (`stored == written` by identity). A refused write
(a strictly newer resident, a
tombstone from an INVALIDATE/CLEAR that landed between the stamp allocation and the compute, or a
resident already carrying the same stamp) would otherwise emit a redundant invalidation for a write
this node already superseded. The dedup removal is gated by the same post-image test: the failing
write's stamp was superseded, so the newer write or invalidation already dropped the flight it
outranked, and a flight created afterwards may be the load filling L1 with the newer value.
Unconditionally invalidating that flight made its fresh value skip L1 and sent every subsequent read
back to the source. Owner: `HotKeyCache.applyWrite`, `HotKeyCache.put`,
`HotKeyCache.executePutAll`.

**A read fill is not a write-through.** The load path takes a pre-read stamp, stores
version-guarded under the resolved fill lifetime, and sends no broadcast. A fill that loses the
comparison leaves the newer entry alone and offers nothing to the renewal scheduler: the post-image
test sees the refusal, so a read whose pre-read stamp is already resident cannot re-arm a renewal
window for a value it never stored. The winning write ran its own invalidation.

**A local invalidation judges the stamp before it condemns anything.** `dropLocal` runs one
`asMap().compute` that keeps a resident whose data version outranks the stamp, skips a stamp an
earlier removal already covered when nothing live is left, records the tombstone and drops the
key's flight only when it is actually condemning something, and cancels the warm task in the same
step — the same order `SyncContext.evict` uses. The failure this closes: the tombstone,
`SingleFlight.invalidate` and `markSuperseded` ran before the guarded `computeIfPresent`, so a
caller that stalled after allocating its stamp killed the flight of a strictly newer write that
landed meanwhile. The value this call then refused to delete was rebuilt by nobody — the load that
would have rebuilt it had already been invalidated at the older stamp — and, with a mid-flight
refresh ticket marked superseded on the way, the key stayed empty until the next read or its hard
deadline. A live but soft-expired resident is still `live` for this guard, so a same-stamp
invalidation hard-removes it instead of settling as already covered. Owner: `HotKeyCache.dropLocal`.

Owner: `HotKeyCache` (`putThrough`, `putLocal`, `refresh`, `applyWrite`, `writeRefused`,
`entryForWrite`), `TransactionSupport`.

**An equal stamp never applies to a local write.** `entryForWrite` uses the same guard as the peer
receiver (`VersionGuard.shouldSkipValueWrite`): a resident carrying the incoming stamp is left
alone. The write path used to allow an equal stamp to overwrite, which is only reachable when two
nodes mint the same stamp — a 10-bit node-id collision with an equal counter. The failure this
closes: the colliding node overwrote its own entry while its peer skipped the forwarded copy, so the
two L1 tables held different values for one key with no message in between to reconcile them, and
the divergence survived until the next write. Owner: `HotKeyCache.entryForWrite`, `writeRefused`.

## Invalidation

**Bump, drop, then broadcast.** Allocate the stamp, remove from L1 **and** from the
SingleFlight dedup cache, then send `INVALIDATE`. Allocating after the removal reopens a window
in which a racing reload is stamped with the old version and then pinned by the invalidate's
higher version.

**An expired resident cannot veto a tombstone.** The per-key guard in
`SyncContext.evict` compares only a live resident. A logically expired entry with a higher
data stamp must not skip the invalidation: the read path already treats it as absent, and
`HotKeyCache.writeRefused` will let a fill that started before the invalidation land once that
entry is expired. Recording the tombstone at the invalidation's lower stamp blocks the older fill;
a fresh fill receives a stamp above the dead entry and is unaffected. The previous guard compared
the raw resident, so a hard-expired higher-version entry vetoed the tombstone and left that older
fill unblocked. `sweep` records the clear watermark before its walk, so its live-resident guard is
cleanup rather than the protection. Owner: `SyncContext.evict`, `sweep`,
`HotKeyCache.writeRefused`.

**A covered stamp cannot condemn anything, and must not kill the key's flight.** `evict` recorded
the tombstone and invalidated the key's SingleFlight unconditionally. A late peer INVALIDATE — a
network-reordered message, or a degradation that lost its race — for a stamp an earlier removal
already covered therefore re-entered the bin with no live resident, rewrote a tombstone that already
covered it and dropped the dedup flight a read had started **after** that removal, so a load
carrying a newer stamp returned its value but was silently prevented from filling L1. `evict` now
settles that case as `EVICT_STALE_TOMBSTONE` without touching the flight and without rewriting the
tombstone. The short-circuit is keyed on the live resident rather than on the tombstone alone: a
resident that is merely soft-expired still has to be hard-removed when the same stamp arrives again.
`applyInvalidate` mirrors the guard by consulting the tombstone only when no live resident exists —
with one, the version comparison already orders the event and a tombstone at or above it cannot
exist. Owner: `SyncContext.evict`, `applyInvalidate`.

**REMOTE-only invalidation follows the same after-commit contract.** A remote-only call allocates
its stamp and broadcasts inside `TransactionSupport.run(immediate, …)`, and the batched form freezes
the caller's key list before deferral. A rollback therefore sends no INVALIDATE/clear at all. The
previous shape broadcast immediately, so a rollback leaked a peer removal; a peer could then
reload the pre-commit value and keep it until its hard TTL, with no compensating message after the
commit. `immediate=true` still runs on the calling thread. `InvalidatePolicy` is the single policy
surface: `HotKeyCache.invalidate`/`clear`/`clearPrefix` read its scope, sync flag and immediate flag
directly, so the facade has no `REMOTE` branch and a local-only call cannot accidentally select the
broadcast path through a second spelling of the same boolean. Owner: `DefaultZeta`,
`HotKeyCache`.

**Batch the wire, not the guard.** A collection invalidation takes one stamp per key (same
bump-first order) and packs `[key, version]` pairs into `INVALIDATE_BATCH` messages of at most
1000 entries. Receivers decompose into per-key tasks on the ordered dispatcher, so a batch entry
still orders against that key's peer `REFRESH`. The per-chunk versions are reserved as **one
contiguous clock block before any drop** (see [Version stamps](sync-and-versioning.md#version-stamps)), so a single write
racing the batch is superseded by it or supersedes it as a whole — the per-key guard never sees a
half-interleaved order.

**One clear message + one watermark.** `clearAll()` allocates one `clearStamp`, sweeps entries
at or below it (a strictly newer concurrent write survives) and broadcasts one
`INVALIDATE_ALL`. Cost is independent of how many keys the instance holds, and an instance
holding none still converges the cluster.

**A clear also kills the pre-clear dedup flights.** The watermark refuses a pre-clear fill, but
a read that starts _after_ the clear must not join a load that began before it: joining would
serve the pre-clear value and skip the reader even though the clear already returned. A
table-wide clear invalidates every flight; a scoped clear invalidates only the flights under its
prefix (`SingleFlight.invalidatePrefix`), and the sync receiver applies the same kill when it
records `INVALIDATE_ALL`/`INVALIDATE_PREFIX`. Unrelated key families keep their in-flight loads,
which is why the scoped path is not a blanket `invalidateAll`. The kill happens **once**, before the
sweep, not per removed key: the watermark recorded first already refuses every pre-clear fill, so a
per-key `invalidate` inside the sweep would only drop flights created by reads that started after
the clear — forcing a duplicate load for every key the sweep touches. Owner: `HotKeyCache.doClear`,
`SyncContext.applyClearBatch`, `SingleFlight`.

**The watermark guards every write path, with bounded versioned tombstones.** `EntryLifecycle` records
the highest invalidation version per key for a bounded retention (10k keys / 10 minutes by default,
(10k keys / 10 minutes by default) plus the table-wide and prefix clear watermarks. Peer applies, load
fills, background refreshes, Worker preloads and the write-through apply (`put` / `refresh` →
`entryForWrite`) all consult the same `staleAgainstInvalidation` check, refusing any fill at or
below the tombstone or watermark. The per-key boundary is inclusive, not strictly newer: even though
`MonotonicStampClock` embeds a 10-bit `nodeId` above the 12-bit sequence, two nodes under a 10-bit
node-id collision can still mint an equal stamp in the same millisecond, and an `INVALIDATE` at the
same version outranks a value write (`SyncType.priority()`), so a delayed same-version write after an
`INVALIDATE` must never re-install the removed value. Without the barrier, a slow read that started
before the invalidation finds L1 absent (nothing to version-guard against) and re-populates the value
the removal just dropped. The write-through apply is the path exposed by construction — it allocates
its stamp, then (for `refresh`) loads, then computes — so the barrier is what stops an INVALIDATE
landing inside that window from being undone by the apply. The defaults outlive any
realistic in-flight read by orders of magnitude; the knobs exist so a mass-invalidation workload can
trade guard window for guard memory instead of letting the size cap start evicting recent tombstones.

**The prefix fast-path bound is the live max, not a historical one.** The prefix snapshot's
maximum stamp gates the `startsWith` walk: a write above it cannot match any live prefix. Pruning
and age-eviction recompute it from the surviving map instead of keeping the highest stamp ever
recorded. Keeping the historical max made every write between the live max and a removed prefix's
stamp walk a table that could not match it; the bound gates only whether the walk runs, never
whether a write is refused, so recomputing it is safe. Owner:
`EntryLifecycle.recordPrefixClear`, `recordClear`.

**One snapshot, not two volatile reads.** `staleAgainstInvalidation` reads the table-wide
watermark and the prefix snapshot from a single volatile reference, so it can never pair the new
table stamp with a post-clear empty prefix map (or an old table stamp with an already-pruned map)
and admit a write both watermarks refuse. The earlier shape read two independent volatiles and
argued the per-key `compute` made the pair safe: it does not. A writer publishes the table stamp
and then empties the prefix map; a reader that sampled the old stamp first and the empty map second
sees a state that never existed and lets a stale fill resurrect a deleted entry. The single
snapshot also removes one volatile read from the write hot path. Owner: `EntryLifecycle`,
`staleAgainstInvalidation`, `recordClear`, `recordPrefixClear`.

**Tombstone expiry runs on the lifecycle clock.** The per-key tombstone cache uses `TimeSource`'s
monotonic axis as its Caffeine ticker, so a tombstone ages with every other deadline in the class —
and tests control it through `TimeSource`'s virtual-clock freeze seam (`freeze`/`unfreeze`) — instead
of a private `System.nanoTime` axis.

The writer side is the other half, and it is easy to lose: **every** removal must record —
`HotKeyCache.dropLocal`, `executeBatchInvalidate`, `doClear`, and the sync receiver's
`SyncContext.evict`/`applyClearBatch`. A local-only invalidation or clear allocates a stamp purely
to tombstone (it is never broadcast), because "nobody else was told" says nothing about the reads
already in flight on this node. A guard that reads state no writer fills is indistinguishable from no
guard at all until the race fires.

**Sends leave the caller; saturation does not drop an invalidation.** INVALIDATE publications run on
the send executor, and a refusal sends the message from the caller's thread instead of discarding it:
a lost invalidation leaves a peer serving a removed value until its hard TTL, which is exactly the
divergence the sync plane exists to prevent. `BroadcastBuffer.invalidatesDropped` now counts only
messages that still never reached the publisher (it reported `false` or threw). Owner:
`BroadcastBuffer.sendInvalidate`.

**A local clear never broadcasts.** `clearAll(InvalidatePolicy.localOnly())` clears one JVM, not
the cluster — peers converge at their own entry TTL; `clearAll` with the default scope is the
converging form. The former `flushLocalEmergency` verb was this exact operation
(`Scope.LOCAL` + `immediate`) wearing a second name, and was folded into `clearAll`;
`unsafe().entries()` / `cleanUp()` / `forgetDedup(String...)` cover diagnostics without exposing raw tables (`raw()` removed).

Owner: `HotKeyCache` (`invalidate`, `dropLocal`, `sweep`, `doClear`), `BroadcastBuffer`,
`SyncContext`.

**Every removal voids the key's in-flight refresh, on both planes.** A refresh ticket that
reserved an entry before the removal and starts its load after it allocates a stamp _above_ the
tombstone, so no version guard refuses its settlement — and a hard renewal whose snapshot crossed
its hard deadline inside that window rebuilds the entry from the snapshot, resurrecting a value the
caller had just deleted. `markSuperseded` is the only signal that says "your reservation is void",
so it belongs to every hard removal: the local `dropLocal`, the local/prefix `sweep`, and the peer
side's `SyncContext.evict` (`EVICT_HARD`) and `sweepEntries` (anything but `SWEEP_KEPT`). The peer
pair was the gap: a remote invalidation cleared L1 and cancelled the warm task, but a queued soft
refresh or renewal could still write the value back. Owner: `HotKeyCache.dropLocal`,
`HotKeyCache.sweep`, `SyncContext.evict`, `SyncContext.sweepEntries`,
`DefaultBackgroundRefresher.markSuperseded`.

## Load protection

### Reload guard and SingleFlight integration

**Every background reload is one guarded path.** `BackgroundReloader` owns the three guarantees a
reload needs and cannot get separately: a **budget**, an **interrupt**, and the **circuit breaker**.
The soft refresh, the hard renewal, the keep-warm renewal and a peer `REFRESH` all submit through it,
so none of them can quietly implement two of the three. Two of the paths shipped without it: a peer
`REFRESH` called `CacheLoader.reload` directly on its worker thread, so a source that never answered
pinned that thread and the key's `RefreshSlot` for good (the slot is released by the settle that never
ran), and both the peer and the local refresh skipped the breaker entirely, so after a shard tripped
the read path stopped calling the source while the two background paths kept hammering it — the
outage was re-fed by the code meant to protect it. A denied admission is `BreakerOpenException`, which
callers degrade like a failure but report as a skip: the source was never called, and charging it as a
second failure would double-count the outage that opened the breaker. Owner: `BackgroundReloader`,
`DefaultBackgroundRefresher.dispatchTicket`, `SyncContext.executeRefreshTask`.

**The breaker settles before any caller sees the outcome.** `reload` returns the _dependent_ future
produced by `whenComplete(settle)`, not the load future. JDK dependents run in LIFO order, so a
caller that attached to the load future ran before the breaker recorded the load: a HALF\*OPEN probe
that had just succeeded still held its slot, so the next request was refused as "probe in flight"
(and a failure still admitted traffic until the callback ran). The comment claimed the opposite
ordering because it read registration order, not stack order. Returning the chain makes the order a
property of the returned future.

**Our own cancellation is not a source failure.** Both entry points abandon the probe instead of
charging a failure when the execution future completes with `CancellationException`: the blocking
path already did, and the asynchronous one settled every non-null failure through `onFailure` — so a
`shutdownNow()` that cancelled a queued reload counted against the data source. The classification is
exact on both sides: the async path tests `failure instanceof CancellationException` on the raw
completion, which is never a wrapped user exception, and `SingleFlight` tests
`unwrapTransport(error) instanceof CancellationException`, which stops at the `ReaderFailure` tag — a
loader that threw `CancellationException` itself stays a reader failure. `reloadNow` also refuses to
start when the calling thread is already interrupted, instead of admitting a probe slot and queueing a
task that `get()` cancels on its first instant.

**A degradation signal carries no stack.** `ReloadTimeoutException` and `BreakerOpenException` never
reach a caller as an API error — every path converts them into a local invalidation — so both are
built with `writableStackTrace = false`. A timeout storm over thousands of keys otherwise paid a full
stack capture per key for a trace nobody reads, and the GC pressure peaked exactly when the node was
already struggling. Owner: `BackgroundReloader.reload`, `reloadNow`, `reloadAdmitted`,
`ReloadTimeoutException`, `SingleFlight.finishFlight`, `finishBatch`.

**A timeout publishes off the shared timer thread.** `orTimeout` fires on the JDK's single,
JVM-global delayer thread, and completing a future there runs every attached callback inline: a
Caffeine bin lock, a breaker update, a log write, a scheduler re-arm, the leader's L1 commit, or the
caller's own `whenComplete` on `WarmGate.prewarm` (`HotKeyCache.warmAsync`). One slow callback therefore froze _every_
`CompletableFuture` timeout in the JVM, including the ones meant to release the very load that was
stuck. `InterruptingAsync` still interrupts the worker inline — that part must be prompt, and it is
what frees the pool thread — but publishes the terminal outcome on a supplied completion executor.
Settlements run on a small dedicated pool, never on the load pool: the settlements that matter most
are those of loads that outlived their budget, and a pool wedged in exactly those loads cannot run
them. The success path still publishes on the worker thread, so the hot path keeps its thread
locality. Owner: `InterruptingAsync`, `ZetaAutoConfiguration.zetaReloadSettlementExecutor`,
`SingleFlight.submitReader`.

**The `ABORTED` sentinel is terminal inside `InterruptingTask.run()`.** In `run()`'s `finally`
block, `state` is cleared to `null` only when `!aborted` (`if (!aborted) { state = null; }`).
Previously `run()` unconditionally wrote `state = null` after reading `aborted = state == ABORTED`,
wiping out the terminal sentinel once a timeout or cancellation had already fired. A subsequent
`cancel()` or racing timeout entering `interruptRunning()` then saw `null` instead of `ABORTED`,
transitioned `state` back to `ABORTED`, and returned `true` — breaking `Supplier -> Thread ->
ABORTED` monotonicity and letting `completeExceptionally(TimeoutException)` proceed as if it had won
ownership again instead of returning early. Leaving `ABORTED` in place makes every later
`interruptRunning()` call return `false` and guarantees single ownership of the abort transition.
Owner: `InterruptingAsync.InterruptingTask.run`, `InterruptingAsync.InterruptingTask.interruptRunning`.

**One settlement point per flight.** Breaker settlement, the L1 commit and the flight's completion
all run in `SingleFlight.finishFlight`, and only after one thread claimed the flight's settlement
bit. The reader thread used to settle inside its own `trySettle()`: when the timeout landed in the
window between that claim and the shared future's completion, the breaker recorded a success and L1
took the value while every caller received `TimeoutException` — a hot key silently cached with a
"downstream is failing" verdict against it. The commit also runs under the flight's re-entrancy
guard, because the flight is still in the deduplication table and not yet complete while it runs: a
commit callback that read the same key would otherwise join this flight and block on it. Owner:
`SingleFlight.finishFlight`, `commitLeaderValue`.

### CircuitBreaker state machine and window

**A stamp names the episode that admitted it, without thread-local probes.** `CircuitBreaker` stamps
carry the `CLOSED`/`HALF_OPEN` episode generation, with one flag bit separating a probe from a plain
admission, and the caller settles exactly one of success/failure/abandoned with the returned stamp.
Binding a `HALF_OPEN` probe reservation to the returned stamp (rather than a thread-local) keeps batch
loads (one thread, many keys) and nested cache calls from consuming each other's probe quota. A
`CLOSED` stamp used to be the constant `0`, so a request admitted before a trip and settled after the
breaker healed was recorded into the _new_ window: one late failure could re-trip a just-recovered
shard. The generation check drops it. Owner: `CircuitBreaker.tryAcquireStamp`, `settle`.

**The breaker is per key, sliding-window, and deliberately asymmetric.** `CLOSED` trips to
`OPEN` when the failure rate crosses the threshold; `OPEN` moves to `HALF_OPEN` after the
timeout; `HALF_OPEN` needs `consecutiveSuccessThreshold` consecutive probe successes to close,
and any probe failure reopens. Counting consecutive successes is what stops a single lucky probe
from closing a still-broken source.

**Exception filtering is by assignable type, and exclusion wins.** `excludeExceptions` never
trips the breaker; `includeExceptions` is the only set that can. A thrown exception matches when any
configured type is assignable from its class, a superclass, or a directly declared interface — so
subclasses and interface implementations count. The whole cause chain is walked (depth-capped),
because a wrapped exception must still match its underlying cause. Names are resolved once and
cached, so a mistyped class does not re-run `Class.forName` per classification.

**An unresolvable include list matches nothing.** The two zero-class outcomes are different
answers: no list configured admits every exception as a failure, while a configured list whose
names all failed to load (`ClassNotFoundException`, `LinkageError` — a typo, or an optional driver
outside the classpath) admits none. Both used to collapse into one empty array, so one misspelled
name silently inverted the operator's whitelist into "every business exception trips the breaker"
and the shard opened on the first one. The list therefore resolves to `null` when unconfigured and
to an empty array when configured-but-empty, and a partial resolution keeps the usual whitelist rule:
an exception matching no resolved name is not a failure. Owner:
`CircuitBreaker.resolveIncludeClasses`, `isIgnorableException`.

**Sharding follows the same longest-prefix rule as policy.** `CircuitBreakerRegistry` holds a
`KeyPolicyRegistry` and asks it for the shard: one exact key, else the literal of the longest
matching prefix pattern, else `_default` (`shardOf(key, DEFAULT_BUCKET)`). A slow `"users:*"`
family therefore trips its own shard and nothing else, while every key of that family lands on the
same breaker, so the rate that opens it is measured over the population that shares the source. The
rule is not a second matcher: the same `startsWith` decision that picks a loader picks the shard,
which is what makes "the family whose source is failing" and "the family whose breaker is open" the
same set. The shipped shape instead guessed from the encoded string: `prefixOf` read the segment
before the namespace delimiter (`U+0000`) first, then the conventional `:` datasource prefix, and
fell back to one shared bucket. Without the delimiter check every annotated key — whose physical
form was `cache\u0000logicalKey` — shared the default shard whenever the logical key held no colon,
so one slow `@ZetaCached` namespace tripped every other namespace with it; when the logical key did
hold one (a composite id, the default-key body), the colon split inside the logical key and
scattered one namespace's failures across high-cardinality shards, preventing the breaker from
tripping and evicting state. Both readings were guesses about a string the caller never wrote.
Injecting the store here costs no dependency edge: `KeyPolicyStore` reads configuration and
builds immutable policies, never touching the cache, `SingleFlight` or a Spring bean, so the breaker
is one more reader of a frozen snapshot rather than a cycle to break with a lazy proxy. Owner:
`CircuitBreakerRegistry`, `KeyPolicyStore.shardOf`.

**Window validation and the exception filters are resolved once per configuration.** Every new
prefix built a `CircuitBreaker`, and each construction re-ran `validateConfig` and resolved
every configured exception name with `ClassUtils.forName` — a classloader lookup and an array
allocation per shard, one `WARN` per shard for each unloadable optional driver class, and a bad
window that surfaced only on the first miss which created a shard. `CircuitBreakerRegistry` now
builds one `CircuitBreaker.Spec` at startup and hands it to every shard, so a bad window fails
the context instead of a request. `enabled` and the thresholds stay live on the configuration; the
window geometry was always baked into a shard's bucket array at construction, so a runtime change
never reached an existing shard either. Owner: `CircuitBreakerRegistry`, `CircuitBreaker.Spec`.

**The breaker machine is one immutable snapshot.** `CLOSED → OPEN`, `HALF_OPEN → OPEN`,
`HALF_OPEN → CLOSED` and the wedged-episode reset each swap one `Epoch` — state, episode
generation, live probe slots, consecutive successes, the episode clock, the probe-credit
multiplier, the monotone window offset and the CLOSED window floor — with a single
compare-and-set, so a failure storm trips once, logs once and stamps the
cooldown once instead of letting every failing thread re-decide. Admission is one retry loop over
that snapshot: a lost CAS means another thread advanced the machine, and the answer is re-derived
from the new epoch. Rejecting on a lost CAS was wrong because the state it lost to may be a
`CLOSED` that had just recovered from a successful probe — the caller then threw
`ZetaSuppressedException` against a healthy breaker. The credit belongs to the same
snapshot: a failed episode's penalty and a recovered episode's reward are applied by the transition
CAS that publishes the outcome, so no reader sees a new state with the previous episode's quota. The
packing is not a micro-optimisation. Those values used to live in separate fields, and every ordering
between them was a window somebody could observe:
a retired episode still advertising free slots (ghost probes admitted into the episode that had
just failed, one recovery failure charged as two, a `CLOSED` publication overwritten by the
reopen it raced), an `OPEN` state whose timer had not been written yet, and an episode-reset
right that a losing CAS could leak — after which no thread could ever open an episode again, so
the breaker stayed `OPEN` until the process restarted. One word means a reader can never see a
state without the quota, credit and timer that belong to it, and a probe stamp is live only while
its generation still matches: a straggler from an older episode settles into nothing.
`HALF_OPEN → CLOSED` publishes the window floor in the same CAS as CLOSED: the epoch advances
`windowOffset` and records `closedWindowIndex`, so an evaluation never counts a pre-close bucket
even when the clock slice did not move. The probe slot release, the winning success and the
transition are one CAS: no transient HALF_OPEN with a free slot is published between the threshold
check and the close, so a ghost probe cannot enter a recovery that has already met its threshold and
an old probe failure cannot reopen it. Only a settlement that meets the threshold closes, and the
close is generation-guarded: a concurrent success that merely continues the streak does not close. A
closer that loses that CAS publishes nothing, so it cannot erase a winner's fresh counts; the floor
is ignored once half a ring has elapsed because the 24-bit index has wrapped. A HALF_OPEN episode
whose probes stop settling is force-retired after `singleTestIntervalMs`, and the same CAS
starts the replacement episode owning one slot (a hung probe cannot pin the breaker; slow-but-alive
probes keep settling and keep the episode alive). Every admitted probe refreshes the last-activity
anchor, so a burst that starts after an idle episode is not mistaken for a wedged one: the timer
measures the last admission or settlement, not the episode's first probe. Without that refresh, the
first burst after a quiet period reset the episode and retired the probes that had just started,
resetting the consecutive-success streak and delaying recovery. Rate evaluation stays per-failure — a collapsing
gate would skip the very failure that completes a same-millisecond burst past the threshold, and
bursts are exactly how a small-volume window trips — while the transition CAS bounds a storm to one
decision and one log line. Disabling the breaker force-closes it to CLOSED with the episode retired
and the window floor advanced, so stale buckets cannot flap it OPEN/CLOSED while disabled. Exception
filters resolve eagerly at construction through the context classloader (Spring `ClassUtils`),
removing the first-classification race a lazy resolve had and surviving layered-classloader
deployments.

**A source that answered "nothing" is not degraded, and only an `OPEN` breaker degrades failures.**
`LoaderOutcome.SOURCE_EMPTY` is the source's own answer, not a suppression, so
`HotKeyCache.resolveLoaded` returns `null` directly without consulting the breaker. On `FAILED`,
`HotKeyCache.resolveFailed` degrades to a hard-valid stale entry only when
`singleFlight.isBreakerOpen(key)` (`OPEN`), never in `HALF_OPEN`: a `HALF_OPEN` shard still admits
its probe, so a failure there — an excluded exception the breaker counts as a success, a probe
failure, or a local `commitRead` error — must reach the caller instead of being silently hidden
behind pre-invalidation data. Surplus loads rejected in `HALF_OPEN` already arrive as
`SUPPRESSED_BREAKER` and take the stale fallback via `resolveSuppressed`. `isBreakerDegraded`
(`OPEN` or `HALF_OPEN`) remains the monitoring predicate for the stall gauge. Owner:
`HotKeyCache.resolveLoaded`, `HotKeyCache.resolveFailed`, `SingleFlight.isBreakerOpen`,
`SingleFlight.isBreakerDegraded`.

**The window is a clock-driven ring, not a scheduled one.** A settlement stamps its bucket with the
aligned effective window index (`now / slideMs + epoch.windowOffset`) and zeroes that bucket when
the index moved on, so the window
advances with traffic and needs no task, no `start()`/`close()` lifecycle and no scheduler to share.
The earlier shape rotated one bucket per `slideMs` from a background timer, which dragged in three
pieces of machinery — a registry-wide scheduler, a lifecycle, and a versioned watermark to detect a
rotation that raced an evaluation — and made the trip decision depend on that timer running. A
stalled rotation froze the window for every shard sharing the thread while the breaker stayed
`CLOSED`, i.e. exactly when it was needed. Reading the clock on the write path cannot stall.

**The trip gate is the volume floor, and that is the whole gate.** Tripping needs
`fail / (success + fail) > threshold` over `requestVolumeThreshold` requests, so a failure count at
or below `requestVolumeThreshold × threshold` cannot trip at any success count. That bound needs no
cross-window state, so it cannot go stale. The previous gate widened it with
`threshold / (1 - threshold) × success` taken from the last evaluation's total; the extra term only
pays off in a very-high-success window, and it cost a packed 16/48-bit watermark that had to be
maintained across every rotation and reset — the maintenance itself became the defect (see _Ruled
out_). Each bucket is one atomic read of a packed word, so the pair it contributes always comes from
one slice; a rotation between two buckets is inherent and bounded by the ring width.

**An empty window has no failure rate.** `requestVolumeThreshold` is `@Min(0)`, so a configuration
of `0` is legal. When `record` discarded a late out-of-order failure, the caller still evaluated
`fail / volume` over an empty window: `0.0 / 0.0` is `NaN`, and `NaN <= failThreshold` is false, so a
healthy breaker opened on a failure that was never counted. `record` now reports whether it changed
a bucket, and `evaluateThreshold` returns on `volume == 0`. Owner: `CircuitBreaker.record`,
`CircuitBreaker.evaluateThreshold`.

**Probe credit is asymmetric, and the episode is the unit.** A failed recovery episode multiplies
the `HALF_OPEN` probe quota by 0.8; a recovered one by 1.1, both floored at 0.25 and capped at 1.0.
Per <em>episode</em>, never per probe: rewarding each probe success (×1.25) against one penalty per
failed episode made a failing episode net-positive — five successes and a failure _raised_ the
quota — so flapping widened it instead of tightening it. The ratio pair is deliberately not
reciprocal (0.8 × 1.1 ≠ 1): a source whose recovery episodes fail more than about one time in three
keeps tightening toward single-probe episodes, and one that recovers cleanly climbs back to full
aggression over a handful of episodes. The penalty or reward is computed into the same `Epoch` swap
that publishes the episode outcome, so the credit can never lag the state that earned it.

**Bucket contention is one packed word, not a monitor per slice.** The window index (24 bits), the
failure count (20 bits) and the success count (20 bits) live in one `long` in an
`AtomicLongArray`. The rotate-zero-increment is one compare-and-set, so a settlement that sampled
an older slice either lands before the rotation or is discarded, never erased by it; the rate scan
takes one atomic read per bucket and gets the index and both counters from the same slice. A
counter saturates at 1,048,575 settlements per slice, far above any plausible per-slice volume, and
cannot overflow into its neighbour. The 24-bit window index wraps after ≈ 4.7 hours at the minimum
1 ms slice and ≈ 194 days at the default 1 s slice. A settlement treats a slot advanced by at most one window as an out-of-order sample and discards
it. A larger forward distance is ambiguous: the slot may be an old slice that wrapped (rotate it),
or a live slot ahead of a settlement whose thread stalled past the window. For the lower half of
that distance the cold path samples the live window once and discards the settlement when the slot
still belongs to the live window set, so a paused writer cannot rotate a live bucket back to an old
window and erase the counters it accumulated; the hot path pays nothing for this check. Any slot
behind the caller is the previous slice or a bucket idle past half the id range and is rotated to
the caller's slice. The residual ambiguity is the wrap itself: a bucket within one ring width
before 2^24 slices is discarded for at most that many settlements, and a bucket exactly 2^24 slices
old contributes its stale counts once before the next settlement rotates it. Owner:
`CircuitBreaker.record`. The packed word also removes the ten `Bucket` objects and their per-object
headers (see [Ruled Out](ruled-out.md#cache-engine-ttl-and-load-protection) for the retired
monitor ring).

**The CLOSED window floor publishes with the state, not as an array reset.** Every CLOSED
transition bumps a monotone `windowOffset` in the same `Epoch` CAS and records the resulting
`closedWindowIndex` plus `closedAtMs`. A bucket stamped before the close is therefore behind the
floor even when the clock slice did not move, so `record` and `evaluateThreshold` ignore it without
rewriting the array. This removes the old `resetBuckets()` loop and, more importantly, its race: a
thread that lost the CLOSED CAS could still be walking the array and erase counts a winner had
already written. A loser now publishes nothing. The floor is ignored once `now - closedAtMs`
reaches half a ring, because the 24-bit index has wrapped and the normal forward-distance test is
authoritative again.

**A below-floor bucket is rotated on the cold path, never on the fast one.** Resetting it in place
was the one rotation that skipped the liveness re-check, and the recovery window is exactly where
that mattered: a settlement thread that sampled `now`, then stalled through a trip and a full close,
came back to a slot behind the new floor and wrote its stale `(window, failure)` into a live bucket,
after which `evaluateThreshold` summed a window that described a breaker two episodes ago and
re-opened a healthy one. It now re-reads the live epoch, the clock and the live window before the
CAS, exactly like an ambiguous forward distance, so a dead slice can neither be re-stamped nor
counted. The hot path is untouched: a settlement inside its own window still pays one packed read
and one CAS. Owner: `CircuitBreaker.record`, `evaluateThreshold`, `Epoch.closed`.

Owner: `CircuitBreaker`, `CircuitBreakerRegistry`, `ZetaCircuitBreakerProperties`.

**A close that arrives through an eviction never re-enters the table.** Caffeine's
`evictionListener` runs inside the atomic removal of the very key being shed, so
`SingleFlight.detach` hands the shutdown remediation to `settlementExecutor` instead of running
`failForClose` on the evicting thread. The failure this closes: with the coordinator closed, a batch
flight detached by size or expiry called `failBatchForClose` → `retireAndFailEntries`, which removes
every elected key from the same `ConcurrentHashMap` — re-entering the removal for the current key and
taking the other keys' bin locks while holding this one, in the opposite order to `electShard`. A
listener exception is swallowed by Caffeine, so the sweep could stop half-way with `BIT_SETTLED`
already set: the remaining keys' waiters and the batch token never completed, and `finishBatch`'s
`trySettle()` thereafter answered `false` forever. A rejected `settlementExecutor` runs the
table-free form instead — `close()` already invalidated the whole table, and a key inserted after
that sweep is retired by the electing thread's own `closed` check — so no flight is stranded and the
eviction thread still never touches the table. Owner: `SingleFlight.detach`, `failForCloseOffBinLock`,
`failForCloseDetached`.

**A stalled thread's circuit-breaker sample is dropped, not re-stamped.** `CircuitBreaker.record`
refuses a settlement whose own window has aged out of the live one, in both the "bucket advanced by
at most one window" branch and the "idle bucket" branch: otherwise a thread stalled past a whole
window writes its dead slice back over the bucket, and that failure is counted as current traffic
(or makes a healthy breaker open). `settle` samples its own fresh `now`, so the threshold evaluation
was already current. Owner: `CircuitBreaker.record`, `CircuitBreaker.settle`.
