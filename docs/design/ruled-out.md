# Ruled Out & Reversed Designs

[← Design Decisions Index](../design-decisions.md)

Each entry was implemented, measured or reasoned about, then removed. Do not re-propose one
without new evidence.

## Contents

- [Cache Engine, TTL and Load Protection](#cache-engine-ttl-and-load-protection)
- [Counting Engine and Local Sketch](#counting-engine-and-local-sketch)
- [Sync, Versioning and Ordering](#sync-versioning-and-ordering)
- [Transport, Wire and Cluster Health](#transport-wire-and-cluster-health)
- [Worker Detection, Cooling and Decision Delivery](#worker-detection-cooling-and-decision-delivery)
- [Annotations, API and Runtime](#annotations-api-and-runtime)

## Cache Engine, TTL and Load Protection

**Lease-on-failure (background-refresh keep-alive).** On every failed refresh the engine extended
the hard deadline to `now + max(remaining, 120 s)`, capped at a 30-minute entry age, re-opened the
retry window at the lease midpoint, and consulted a `LeaseClassifier` to refuse definitive errors.
It made a declared 5-minute hard TTL a 30-minute one on exactly the keys whose source was
unhealthy, and it turned a business exception raised by the loader into a renewal of data the
business had already deleted; the classifier, the staleness cap, the lease table and its meters all
existed to bound a promise the framework should not have made. The replacement keeps the
operational property without the extension: a failed or empty refresh closes the retry window at
the existing hard deadline, so the failing source is not re-hit per read and the entry still exits
when its owner said it would. _Ruled out:_ keeping the lease behind a flag — "bounded staleness of
up to 30 minutes" has to be expressed by the caller's TTL, or the number in the annotation means
nothing.

**A per-namespace Hot TTL policy (`HotTtlPolicy.PRESERVE` / `EXTEND_*`).** It let a HOT decision
rewrite an entry's windows from a "normal baseline" carried on the entry, so the same key could be
served for an hour under a five-minute declaration once traffic rose — the hottest keys were the
stalest data. It also made every load, write, refresh, peer apply and promotion responsible for
carrying four durations and the baseline forward; one missed copy changed the caller's freshness
contract silently. The 2.0 model removed the policy, the per-entry decision stamp, the state machine
and the dual baseline together, and made the caller's declaration the only lifetime. _Ruled out:_
keeping the mechanism behind a default of `PRESERVE` — a second owner of the deadline that is
merely switched off is still a second owner, and every rewrite site still had to preserve it.
Owner: `TtlPolicy`, `CacheEntry`.

**Two independent volatile watermark reads.** The claim was that the per-key `compute` made the
pair safe, because a clear records its table watermark before the sweep and a fill either observes
the watermark or is removed by the sweep. It does not: the prefix map is pruned in the same write,
so a reader that sampled the old table stamp and then the post-clear empty map observed a state
that never existed and admitted a stamp both watermarks refused — a deleted entry resurrected in
L1. The table stamp and the prefix map now publish as one immutable snapshot behind a single
volatile reference, which also removes one volatile read from the write hot path. Owner:
`EntryLifecycle`.

**`CompletableFuture.join()` for a follower.** It ignores interrupts, so a follower of an inline
leader — the path with no timeout budget — could not respond to shutdown or request cancellation.
The join uses `get()` and restores only the waiting thread's flag; the reader's flag is restored
by the thread that observed the interrupt. The reader-failure tag is a plain `RuntimeException`
for the same reason: `get()` unwraps a `CompletionException` and would lose the tag. Owner:
`SingleFlight.settle`, `runInline`, `loadIsolated`.

**MVCC version chains in L1.** A per-key version chain plus a read-visibility rule would not remove
the read-path predicates: the cache's unit of consistency is one key, `ConcurrentMap.compute`
already publishes a new immutable `CacheEntry` atomically, and `dataVersion`/`decisionVersion`
already order writers. MVCC's core guarantee — a reader pinned to an older snapshot — is the
opposite of the cache contract, which must never serve a value an applied invalidation has
superseded. A chain also adds a per-entry pointer, multi-version retention and a reclamation rule
(refcount/epoch) on the hottest path, while the batch read deliberately promises no multi-key
snapshot. The scattered predicates were consolidated instead: `classifyHit` for reads and
`writeRefused` for writes. Owner: `HotKeyCache`, `EntryMutations`.

**A four-tier TTL encoding (2-bit unit + 30-bit mantissa).** It bought a range (~122k years) no
cache uses and charged for it with a unit ladder, a reserved mantissa to keep the permanent
sentinel unambiguous, and a ceiling-rounding argument repeated at every tier. The one-switch form
— bit 31 selects seconds, bits [0, 31) carry the magnitude, `Integer.MIN_VALUE` is permanent —
keeps the same four bytes, covers 68 years, and reduces idempotence to "a decoded second count
lands in the seconds unit again" (`CacheEntry.encodeTtl`).

**A distributed lock (`LockProvider`/`RedisLockProvider`).** One implementation, no second
provider, no in-tree caller: a lock that only one deployment could supply left other deployments
silently unprotected while callers believed the cache serialized their load. Cross-instance locking
is the application's problem.

**An L2, a regionalized keyspace, or a logical hot limit.** A second tier or a per-region key
space adds a consistency problem Zeta does not need, and a per-region hot limit would let two
regions independently warm the same key while each believed the other's heat was capped; L1 + TTL
convergence is the product.

**A sharded local table (`zeta.local.shard-count`).** The property was bound, documented and
advertised as partitioning L1, but no code read it: an operator could tune a shard count that never
changed capacity, eviction or lock contention while `HotKeyCache` owns one Caffeine table. It
implied a partitioning feature that does not
exist; removed with its metadata entry and CONFIG rows. Owner: `ZetaCacheProperties` (formerly `ZetaProperties`).

**Value compression / a value codec in L1.** Per-hit decompression for values that are often
incompressible, plus a second place where the stored form differed from the caller's value.
Values are stored as passed.

**Null caching, negative caching, a null sentinel.** Conflates "absent" with "cached absence",
forces every reader to distinguish two empties, and interacts badly with admission and
versioning.

**Keeping a completed result in the dedup table until a TTL expires.** SingleFlight is dedup, not
a cache: a completed-result window would serve a value nobody revalidated and make a later miss
return stale data until the window aged out. The leader retires its flight as soon as the load
settles — success and failure alike — so a later miss re-runs the reader; there is no completed
result to invalidate in `finally` because the settlement path already removes the flight.

**`CALLER_RUNS` on the load or send pool.** A correctness bug, not back-pressure: a saturated
load pool would run the loader on the caller's thread inside a cache bin lock, and a slow source
would then stall every reader of the key instead of shedding the request.

**Inter-bucket padding in the breaker failure counter.** `failureCounts` used a 128-byte stride
(`long[buckets × 16]`) to give each time bucket its own cache lines, but every concurrent failure
write targets the one live bucket — padding cannot reduce that contention, while it taxed every
rate scan with a cache miss per bucket and cost 16× the memory. The only cross-bucket writer is
the rotation's reset of the bucket it enters, too rare to justify the layout. Replaced by a plain
contiguous `long[]`. Owner: `CircuitBreaker`.

**A monitor per breaker bucket.** Each time slice carried its own `Bucket` monitor, on the premise
that ten buckets spread settlement contention across the window. They do not: the buckets are clock
slices, not thread shards, so every concurrent settlement of the live slice targets the same
monitor while the other nine sit read-only until the clock reaches them. The monitor also made the
rate scan take one lock per bucket. Replaced by one packed `window | failures | successes` word in
an `AtomicLongArray`: the rotation is one CAS, the scan is one atomic read per bucket, and the ten
objects disappear (see [Load protection](cache-engine.md#load-protection)). Owner: `CircuitBreaker`.

**Folding the breaker's `Epoch` into one `long`.** All nine fields fit the bit budget only after
truncating the generation and the timestamp precision, and the premise was that CLOSED traffic pays
for them. It does not: the CLOSED path only reads the immutable reference, and a new `Epoch` is
allocated a handful of times per HALF_OPEN episode — a few objects per recovery, not per request.
Trading timestamp wraparound and generation truncation for those allocations is a negative-return
optimisation, so the reference stays. Owner: `CircuitBreaker`.

**A versioned success watermark in front of the breaker's success sweep.** The trip gate packed a
16-bit window version above a 48-bit success total so a steady-failure window could skip the
`buckets × cells` sum, and the write-back compared-and-swapped it under a version check. Every
rotation and every reset had to bump that version, and the CAS compared the _shifted_ version
against the _raw_ packed value: it could only succeed while the stored total was zero, so the
second evaluation of any window that had seen a success spun forever on the settling thread. The
rotation calls `evaluateThreshold` last, on the same shared thread, so the spin also trapped the
only thread that could have advanced the version — a permanent livelock of the failing request and
of every shard's window, with the breaker still `CLOSED`. Deleted rather than repaired: the volume
floor alone is an exact gate, needs no cross-window state, and leaves nothing to keep in sync. Owner: `CircuitBreaker`.

**A separate `lastHalfOpenAttempt` gate, and episode retirement by zeroing the quota.** Two fields
and a packed `probeState` for one state machine, and every gap between them was reachable. The
`OPEN → HALF_OPEN` right was a flag reset by each episode exit, so a thread that won the flag and
then lost the quota CAS left it set while the state went `OPEN` — no path resets the flag in
`OPEN`, so every later admission failed the same CAS and the breaker never probed again (a
permanent `OPEN` until restart). Retiring an episode as `(generation + 1, slots = 0)` was
indistinguishable from a fresh episode to any thread that read the packed quota before the state
write landed: it admitted a probe into the episode that had just failed, which could reopen again
and pay the credit penalty a second time, or close the breaker just before the reopening thread
overwrote it. Both windows are gone once state, generation, quota, credit and timer are one immutable
`Epoch` swapped by one CAS (see [Load protection](cache-engine.md#load-protection)). Owner:
`CircuitBreaker`.

**A table-wide flush for a prefix clear.** It is wrong for the same reason prefixes exist — clearing
`users:` would evict every `orders:` entry and, worse, advance a watermark that blocks their fills.
The single-table argument only ever justified one _storage_ structure, not one eviction scope.
Owner: `HotKeyCache.clearPrefix`, `EntryLifecycle.recordPrefixClear`.

**Admitting a whole batch on its first key's shard.** The breaker prefix exists to separate failure
domains, and one admission for a mixed batch breaks it in both directions: a healthy family queued
behind a sick one trips with it, and a sick family's keys queued behind a healthy one bypass an open
breaker and keep hitting the failing source. It also spends one `HALF_OPEN` probe on a batch that
belongs to neither domain. Grouping by `CircuitBreakerRegistry.shardOf` costs a grouping map only
when the batch actually spans shards. Owner: `SingleFlight.loadBatch`,
`CircuitBreakerRegistry.forEachShard`.

**A Lombok `@Builder` or mutable draft wrapper beside `CacheEntry.create`.** Two construction APIs for
the same entry let a caller supply raw timestamps that disagreed with the durations, bypassing TTL
validation and deadline arithmetic; a separate mutable `EntryDraft` builder also allocated an
intermediate object on every write and re-encoded packed TTL fields on soft-expiry re-arms.
`CacheEntry.create`, `withSoftExpireAt`, and `withRefreshed` are the only entry-construction paths
now; `CacheEntry`'s constructors are `private`, and `TtlPolicy` owns all deadline arithmetic.

**A global soft TTL (`zeta.cache.soft-ttl`).** One property opened a stale-while-revalidate window
for every entry in the deployment, arming background refreshes that run the loader outside the
caller's transaction, security and MDC context — a method whose body depends on request-scoped
state silently refreshed under a context its author never chose, and a deployment could only switch
soft windows off fleet-wide. It also fought per-key declarations: prior fallback shapes let a
global soft default resurrect a window a method had explicitly disabled, and made "inherited"
resolve to a moving global value instead of the pattern contract. The property is removed: a soft
window exists only where a caller declares one through `@ZetaCached`, `@ZetaPut`,
`ZetaKeyPolicyConfigurer` or `PutPolicy`, or inherits it from a pattern contract, and an
undeclared soft tier resolves to disabled. Owner: `ZetaCacheProperties`, `TtlPolicy`,
`KeyPolicyStore`, `HotKeyCache`.

## Counting Engine and Local Sketch

**`LongAdder` as the cold table's value type.** Striped, lock-free and the obvious default, but
`LongAdder` has no seeding constructor: publishing a first insert as `new LongAdder(); add(delta)`
executes a lock-prefixed CAS on an object no other thread can see yet, once per cold key, and costs
32B against `ColdAdder`'s 24B. The replacement keeps the striping by spilling into a `LongAdder` on
the first failed CAS — the contention case pays one extra indirection, the uncontended case (80-90%
of a Zipfian tide's cold tail) pays nothing.

**Deferring the incumbent split until after the decay.** A saturated tide (`remain >= hotLimit`)
promotes nothing, so its `splitIncumbents` pass is pure waste, and the saturation is only known
after `decay`. The reorder is not available: the split's entire input is the PRE-decay beacon
membership (a halving decay turns an evidence-2 member into evidence-1 or 0), so splitting after the
decay would classify renewing incumbents as newcomers and let the capacity break evict them — the
one thing the renewal-first ordering exists to prevent. The redundant split stays; it is bounded by
the view the selection already walked.

**Hashing every snapshot entry during the sweep.** `allHashes` cached one `mixHash` per key so the
promotion pass could re-read it, but only the keys that clear a threshold filter are ever tested
against the beacon (~1k of 100k at `hotLimit` 1024) and the saturated branch recomputes anyway, so
the array cost a full 400KB write plus one `String` dereference per entry for ~1% use. Deriving the
hash inside the filtered loops is never worse: the number of avalanches equals the number of keys
actually tested.

**`HeavyKeeper.warm` (persisted-snapshot warm-up).** The sketch-seeding contract was correct
(membership + sketch, outside the admission lock), but no production path ever restored a
persisted snapshot — the only callers were tests and benchmarks. Deleted with the `TopK.warm` /
`TopK.estimatedCount` surface; a future warm-up should re-seed through `addDirect(Map)` and
re-derive the sketch-seeding discipline it had. Owner: `HeavyKeeper`.

**`LongAccumulator` for TopK membership counts.** `reset()` drops concurrent accumulates; a CAS
re-synchronisation loop does not.

**A map-shaped delivery snapshot (`Map<String, Long>`).** _Ruled out._ A per-tide `HashMap` costs
one `HashMap$Node` per key plus a boxed `Long` outside the cache window, and the reporter's shard
pass immediately re-expanded it into per-Worker maps. The shipped snapshot is
`TideSnapshot(String[] keys, long[] counts)`: the deliverer fills the two primitive arrays once,
`AccessCounter` merges them into the sketch and hands the same arrays to the reporter, and the
reporter shards directly from them without allocating per-key boxes. Keeping a `Map` also kept a
second shape that every consumer had to copy. Owner: `WaveCounter.tideWatcher`, `TideSnapshot`,
`AccessCounter.onTide`, `DefaultKeyReporter`.

**Inheritance-boundary pads for the counter's reference fields.** _Ruled out._ A five-class split
(`LeadPad → HotRoFields → HotPad → HotRwFields → HotPad → WaveCounter`) was proposed to put the
routing references (`beacon`, `hotLocals`) and the deliverer-written ones (`reservoir`, `shutdown`)
on separate lines. JOL on the built class shows it does not: HotSpot lays the hierarchy out in one
pass and groups equal-width fields across it, so `reservoir` landed at offset 172, four bytes after
`hotLocals` at 168 — same line — while the object grew by ~250 bytes. The pads earn their place where
the zones on either side happen to fall into different width groups (`Ceils`, measured JOL 0.17:
writer fields at 136-176 with compressed oops / 136-200 uncompressed, deliverer `drained[]`/`lock`
at 304-316 / 328-352, instance sizes 320 B / 352 B; see the measured-layout table in
[heat-and-counting.md](heat-and-counting.md)). Isolating `reservoir` from the beacon
would spare the beacon line one invalidation per rotation — 20/s at the default cadence — and every
cold add must read the reservoir line anyway, so the split bought a larger object and no separation.
Owner: `WaveCounterHotFields/HotPad`, `WaveCounterHotPad`.

**Direct-ingesting a no-reporter tide into the local sketch.** The tide pacer compresses a burst
toward 50 ms to drain the reservoir, so feeding it straight into the sketch would hand the sketch up
to 10× the configured ingest rate during the exact scan the accumulator exists to batch, re-feeding
the sketch stripe locks the read path was rewritten to avoid. `mergeIntoSketches` keeps the
accumulator as the sketch-cadence bridge even when no reporter is wired. Owner: `AccessCounter`,
`AccessCounter.mergeIntoSketches`.

## Sync, Versioning and Ordering

**Dropping an INVALIDATE at send-pool saturation.** The send executor's refusal was counted in
`invalidatesDropped` and the message was gone, on the reasoning that a peer converges through its
hard TTL. It does not converge to anything a reader wants: a deleted or rewritten key keeps being
served, at full freshness, for the rest of that TTL, and a saturated pool correlates with exactly
the write bursts that produce the invalidations. The refusal now falls back to the caller's thread —
the write path pays the send instead of the cluster paying a stale read — and the counter keeps only
messages that never reached the publisher. Owner: `BroadcastBuffer.sendInvalidate`.

**Redis for versions, rules, locks or epochs.** Four roles, one dependency, and the degraded
dual-space arbitration was itself the source of a read-your-writes defect (`0` meant both
"version zero" and "no version"). Replaced by the node-local stamp clock with a merge floor, rules
published from the Worker's own configuration, and a file-backed epoch. No compatibility layer.

**Blocking the stamp clock on sequence overflow.** It serialized every write on one monitor and
produced p99 spikes on cold-start paths. Rolling the stamp forward arithmetically is monotone and
wait-free.

**Running a peer REFRESH load on the ordered dispatcher.** _Reversed._ The dispatcher pool was
sized for O(1) applies, so putting the blocking `loader.load` on it made a slow source or a
REFRESH storm occupy every scheduler thread; INVALIDATE and CLEAR sat behind the load and a
cross-node invalidation could miss its hard-TTL window. The fallback then moved refused messages
onto the sync consumer thread, exactly the path the dispatcher exists to keep free. The dedicated
refresh executor keeps one active load and one parked replacement per key; the cost is a second
pool and a per-key slot table, and the benefit is that backpressure on loads cannot delay a
removal. Owner: `SyncContext`.

**Reloading every cold key a peer names.** _Reversed._ A REFRESH broadcast reaches every instance,
so loading an absent key unconditionally multiplied the source read by the cluster size and wrote
entries no instance had served, evicting the local working set. A cold key is now a prewarm
decision: it reloads only when the pattern's prewarm trigger accepts the heat signal, otherwise
it records a versioned tombstone (zero I/O). The cost is that a key whose prewarm is off stays
absent on a peer that never read it, which is exactly the declared policy. Owner:
`SyncContext.canColdRefresh`.

**Sweeping a clear on every forwarded copy.** _Ruled out._ The per-key tombstone has no equivalent for
a table-wide or prefix clear, so W Workers meant W full-table sweeps, W `SingleFlight` invalidations
and W `afterClear` callbacks for one logical operation. The receiver now records the effective clear
watermarks it already applied and settles a later copy as a skip. Owner:
`SyncContext.applyClearBatch`.

**Re-stamping every refused copy of a peer version independently.** _Ruled out._ A clock-ahead
peer's version is refused on every delivery, and minting a fresh local stamp per copy produced a
monotonically increasing sequence for one old frame: a REFRESH reloaded the source once per Worker,
and a local write that landed between two copies was overwritten by the second copy's higher stamp.
The re-stamp is cached per peer version for a short bounded window. Owner:
`SyncContext.resolveEffectiveVersion`.

**Value-carrying `PUT` sync frames and a Jackson polymorphic payload codec.** _Reversed._ Shipping
serialized cache values over the sync plane required a `put-max-bytes` cap, shallow root-container
normalization (with a pre-copy size check — `2 * size + 23` bytes for lists/sets, `5 * size + 23`
for maps under `WRAPPER_ARRAY` — to prevent GC spikes on multi-megabyte views before Jackson
aborted at the byte cap), and a custom `PolymorphicTypeValidator` to block deserialization gadgets.
Three security traps made that validator brittle: `BasicPolymorphicTypeValidator.allowIfSubTypeIsArray()`
admitted arbitrary array component types; whole-package prefixes admitted gadget classes such as
`java.util.logging.FileHandler`; and returning `ALLOWED` from `validateSubClassName` skipped
`validateSubType` completely, letting `java.util.ArrayList<com.evil.Gadget>` pass unchecked
(requiring `INDETERMINATE` and recursive generic-argument validation). The sync plane now carries
only version stamps and invalidation/refresh intent (`REFRESH`, `INVALIDATE`, `INVALIDATE_ALL`,
`INVALIDATE_PREFIX`), eliminating value serialization, payload caps and gadget surfaces altogether.
Owner: `CacheSyncPublisher`, `SyncContext`, `WireCodec`.

**A second Snowflake generator solely for message trace IDs.** It duplicated the same layout, epoch
and node resolution behind a separate bean and a second lock-backed allocation path for a value that
orders nothing. Message trace IDs are minted from the cached `TimeSource` wall clock instead, so a
send never contends on `StampClock` or burns a sequence slot of the 4096/ms window. Owner:
`StampClock`, `TimeSource`.

**Allocating node IDs by registering with the Worker cluster at startup.** It couples App
initialization to the Worker plane and leaves the ID ambiguous when an App starts during a Worker
partition; a configured ID (or a unique instance ID) is local, visible in the startup log, and has
no availability dependency. Owner: `NodeIdentity`.

**Ordering a node-ID collision pair by instance ID so only one side yields.** It assumes both sides
publish: a read-only instance never sends a frame, so its peer can never observe the collision and
can never learn that it was the side required to yield, while the reader keeps minting stamps that
collide with the writer's within the same millisecond — skipped by the equal-version guard for the
life of the process, with no TTL to rescue it because every new write re-collides. An unconditional
heal on the observing side always converges in one frame. Owner: `NodeIdentity`, `MonotonicStampClock`.

**Persisting a healed node ID to disk (`zeta.local.state-dir`).** Storing a
`node-id-<crc32 of the instance id>` record so a restart resumed the healed ID traded a bounded,
self-closing window for hidden host-local state: the ID stopped being a function of configuration
(two identical replicas could hold different IDs), the write ran inside the heal lock on the decode
thread (putting a blocking filesystem call on NFS in front of every subsequent frame), and it silenced
`nodeIdCollisions` and the startup WARN that a static conflict is still configured. Never shipped.
Owner: `NodeIdentity`.

**Equal-version `REFRESH` overwrites in `VersionGuard`.** _Reversed._ Treating an equal `dataVersion`
as an apply for value writes let duplicate `REFRESH` redeliveries re-fetch the origin and extend
entry TTLs, while allowing a stale background load whose creation-time stamp equaled the resident's
to pass through the same guard. `VersionGuard.shouldSkipValueWrite` now skips `resident >= incoming`
(only strictly newer stamps write values), while `VersionGuard.shouldSkipRemoval` keeps
`resident > incoming` so an `INVALIDATE` or clear at the exact same version still wins over a value
write (`SyncType.priority()`). Owner: `VersionGuard`, `DefaultBackgroundRefresher.RefreshTicket`.

**Unbounded clock-skew merge, or persisting a refused peer stamp next to an unraised floor.**
Merging observed peer stamps without a forward-drift bound lets one peer with a clock hours ahead
raise every node's floor, leaving every local write numerically below it until physical time catches
up. Conversely, persisting a refused peer version without raising the local floor blinds every later
local write to that key for the entire lead duration. Refused stamps are therefore re-stamped with a
fresh local stamp at apply time on the ordered dispatcher. Owner: `MonotonicStampClock`,
`SyncContext`.

**Minting TTL deadlines from the cached wall clock (`TimeSource.currentTimeMillis()`).** It made
every TTL a function of the machine's clock adjustments: a forward step larger than elapsed real
time plus the 5 s tolerance is slewed at twice real time, so a declared 10-minute TTL elapsed in as
little as 5 minutes of real time — and `remainingHardTtlNanos` fed that slewed duration to Caffeine,
whose own ticker counts `nanoTime`, so scheduled eviction and declared lifetime disagreed. Deadlines
now live exclusively on `TimeSource.monotonicMillis()` (pinned by `TimeJumpTest`). Owner:
`TimeSource`, `EntryLifecycle`.

**A separate `running` flag beside `TimeSource`'s cached wall clock.** It made every read pay a
second volatile load and let the flag and the cached value describe different instants. Encoding the
running/stopped state in the sign of `currentMillis` keeps a running read to one volatile load and
publishes transitions atomically. Owner: `TimeSource`.

**Folding `closed` and the pending budget into one `AtomicLong`.** The budget deliberately uses a
striped `LongAdder`: every submission adds to it, and `sum()` with the two or three sync-consumer
threads that submit is a base-field read, not a cell walk. A single word would put every submitter
on one cache line and make settlement vulnerable to a borrow that clears the closed bit when the
budget is discharged after `close()`. The separate volatile `closed` read is cheaper than that
risk, and it is also the guard that stops a granted batch's `finally` from subtracting after
`close()` has reset the counter. A settlement that read `closed` just before the reset can still
drive the counter negative, but only after close: no admission reads it then. Exact conservation
would need an `AtomicLong` for every submitter or an atomic grant claim on every cycle, trading the
hot-path design for a value nobody observes. Owner: `KeyDispatcher`.

**Applying a self-INVALIDATE echo (removed).** `SyncType.ignoresSelf()` exempted the single-key and
batched INVALIDATE from the loopback filter, on the theory that re-applying the removal on the
sender healed a reload that started before the invalidation was stamped. It did not: `dropLocal`
records the tombstone before its bin-locked removal and every write path re-checks that tombstone
inside the same `asMap().compute`, so the older fill is either removed or refused without the echo.
What the echo did do was break `InvalidatePolicy.Scope.REMOTE`, which promises to leave local L1
untouched: the sender's own broadcast came back and deleted the entry it had just refused to delete.
It also re-invalidated the key's SingleFlight at a stamp the sender had already covered, discarding
the fill of a read that started afterwards, and fired `SyncPolicy.admit`/`SyncHook.afterInvalidate`
on the sender for an event it had already applied. The filter now drops every self-originated
message after app isolation, and `ignoresSelf` is gone. Owner: `SyncReceiver.onFrame`.

## Transport, Wire and Cluster Health

**Merging both directions into one bidirectional stream.** One BIDI call would halve the per-pair
objects — one HTTP/2 stream, one call object, one serializing executor — and let the tenant ride on
a single metadata handshake. The case for it rested on a claim this document used to make and that
is false: that one shared stream would put a decision behind the largest report payload in flight.
HTTP/2 gives each direction of a stream its own flow-control window, so a report delays no response
either way. What the split actually buys is that the two directions differ in kind: the uplink pulls
a bounded number of messages, a memory bound, while the downlink queues under a per-session frame
and byte budget and drops, a loss policy. Merging would also let one status code answer for two
planes, where an uplink refusal on the metadata gate and a downlink refusal on `TAG_SUBSCRIBE` /
`TenantGate` metadata are distinguishable in the log. Owner: `TransportMethods`, `SessionRegistry`.

**A typed header map as the wire contract.** Every frame carried a topic string plus a
`Map<String,Object>` whose values were tagged (`VAL_STRING`, `VAL_LONG`, `VAL_FALSE`, …) so a plane
could read a number "the same way on any transport". It cost a `HashMap`, boxed `Long`s and six
serialized key names per message on both ends, and the receiving side paid for defence against
shapes the sender could not actually produce: a broker had delivered text headers as `LongString`, so
a node id read with `instanceof String` fell back to the body — which a heartbeat leaves empty — and
dropped a live Worker; `Messages.readString` existed only to paper over that, and the type
discriminator had the same failure mode under any other `CharSequence`, which silently dropped every
heartbeat before the health update and made the ghost-COOL guard see every Worker as dead. One direct
stream between two copies of this library makes the sender and its value types known, so the envelope
was replaced by a fixed field layout per plane and the readers were deleted rather than kept as a
compatibility layer. Owner: `WireFrame`, `WireCodec`.

**The health-view slot table.** It gave each Worker a dense slot and carried the slot in the
decision stamp so the (then current) Decision-Validity probe could skip one map lookup. An isolated,
clock-free JMH probe put the slot form at ~3.5 ns against ~8.3 ns for the map-plus-array fallback;
with the monotonic clock read both forms pay (~45–50 ns), which dominates the difference. A
slotless design also drops the array from the fallback, leaving a net advantage of a few
nanoseconds at the cost of a second index, a second table, a stamp field and three `HealthView`
methods. At 1M HOT probes/s the table bought well under 0.5% of a core. Removed; `DecisionStamp`
carries only
node, epoch and version, and the probe is one `records.get` plus the shared liveness judgment. Owner: `ClusterHealth`.

**Publisher confirms.** All three publish paths are state-oriented; confirms add latency and
channel pressure for no durability gain, and a lost confirm used to be retried on a path whose
next state broadcast already superseded it.

**A damped admission limiter on the report path (`BbrRateLimiter`).** It admitted a flush against a
Little-Law estimate (`maxPass × minRt / bucketDuration`), a damped baseline, a cubic position ratio,
CPU derating and a downstream-yield step. The estimate measures the publish concurrency the reporter
already achieves, not the capacity of the publish pool: at the default cadence and millisecond
publishes it reads below 1, so `minInFlight = ring.nodeCount()` decided every admission and the
window, bucket, CPU and cooldown knobs changed none. That floor is one flush's fan-out, not the
consumer count, so a slow transport capped in-flight below the number of publishing threads and whole
flush cycles were dropped that the queue would have absorbed. The bounded queue already bounds the
backlog in count (`queue-capacity`) and in age (5 s staleness). Removed with its interface, six
properties and eight meters. _Ruled out, too:_ the separate sampled CPU monitor
(`SystemLoadMonitor`) that once fed the derate — a 500 ms poller, an EMA, a `zeta.cpu.load` gauge and
two tuning knobs for a signal that was never on the admission path's critical resource. Owner:
`DefaultKeyReporter`, `ZetaReportProperties` (formerly `ZetaProperties`).

**A second `RabbitAdmin` to pre-declare exchanges.** Boot's admin was `@ConditionalOnMissingBean`
on the `AmqpAdmin` return type, so a second admin silently switched it off and left every
exchange, queue and binding undeclared. The control-plane exchange was declared from the
publishing template instead. Both are gone with the broker: a session registers itself, so there is
no topology to declare.

**Majority-quorum cluster health.** The denominator was never wired, so the documented behaviour
and the real behaviour disagreed. One third of observed Workers is the honest contract.

**Removing a session by `(appName, instanceId)` value.** _Ruled out._ The index was a set per app and
deregistration iterated it for the matching instance id, so a late cancel from a displaced stream
removed the replacement that had just been installed under the same id: the new connection stayed at
HTTP/2 and silently received no decision. The empty-set removal was also a check-then-act race — a
concurrent `open` could add to the set between `isEmpty()` and `remove(appName, sessions)` — and
closing a displaced session inside the map's `compute` inverted the lock order against the
broadcast's session write. The index is now one flat `instance -> session` map (each tenant owns its own `SessionRegistry`, so
a tenant level inside the registry would group sessions no broadcast can distinguish), removal is
`remove(instanceId, session)` identity-checked, and close hooks run outside every bin lock. Owner:
`SessionRegistry`.

**Resetting the reconnect attempt when `open()` returns.** _Ruled out._ `open()` starts asynchronous
calls and returns before the connection verdict arrives, so an unreachable Worker's `onError` found
the counter already at zero: every retry used the 250 ms floor, and every App multiplied the load on
the failed node. The counter now advances per scheduled retry and resets only on a delivered
downlink frame. Owner: `GrpcTransport`.

**Re-salting or dropping colliding virtual nodes on the hash ring.** Re-salting a colliding vnode
into the next free slot made a surviving node's positions depend on which other nodes happened to be
present, breaking the minimal-disruption contract; dropping the loser after bounded retries silently
lost virtual nodes. Deterministic sort-dedup (lower node index wins) keeps positions invariant
across membership changes. Owner: `ConsistentHashRing`.

**Maglev or Rendezvous/HRW routing in place of the consistent-hash ring.** Maglev offers O(1) lookup
but reshuffles more keys on rebuild than a ring's minimal-disruption guarantee and has no equivalent
of the `isAlive` probe walk, while lookup is a small fraction of the reporter's flush path.
Rendezvous/HRW is deferred unless routing CPU or distribution ever measurably hurts. Owner:
`ConsistentHashRing`.

**Replacing the Worker epoch file with a monotonic clock, unpersisted state, or an external store.**
A monotonic clock resets per boot and is anchored to the wall clock at the one startup instant that
matters; comparing against "the last epoch" without persisting it cannot read state that only lives
in Apps' `HealthView` and queued report headers; allocating epochs from Redis or etcd reintroduces
a stateful dependency. Owner: `WorkerEpochStore`, `WorkerIdentity`.

**Dynamic report-interval tuning (`ReportFeedLoop`).** _Reversed._ The previous shape ran a
rate-space `damon_feed_loop_next_input` controller (`shadow` / `on` via `report-interval-tuning`,
`report-interval-target-batch`, `report-interval-min-ms`, `report-interval-max-ms`) that adjusted
`KeyReporter`'s flush cadence toward a projected target batch size and disabled `TidePacer`'s
backlog ramp in apply mode. In practice, operators had to reason about two interacting controllers
and quantization error across the Worker's sliding window (a stretched interval of 800 ms inside a
1 s window held up to two batches and over-counted ~1.6× steady traffic), while adding configuration
and state for little benefit over a fixed interval. Removed; reporting runs on the fixed
`zeta.report.interval` base (default `50ms`) with `TidePacer`'s backlog ramp and empty-tide ladder.
Owner: `KeyReporter`, `AccessCounter`, `TidePacer`.

**Treating empty snapshots as censored in `ReportFeedLoop` (historical).** When `ReportFeedLoop`
existed, `shadow` mode's fixed window forced every accepted non-empty sample to at least `1/W0`, so
the smoothed rate could never fall below one key per window: `shadow` pinned at `targetBatch × W0`
and `on` never backed off from the high-traffic cadence. Zero remains a real measurement, so
`WaveCounter` still delivers empty windows (only `destroy` suppresses a final empty batch). Owner:
`WaveCounter` (formerly `ReportFeedLoop`).

**Dual cadence controllers (`TidePacer` + `ReportFeedLoop` tuner) or proportional-to-floor steps (historical).**
Letting both `TidePacer` and the removed feed-loop tuner move the base interval made the measured
window diverge from the applied input — the open-loop error that motivated removing dynamic tuning
altogether. Owner: `TidePacer`, `KeyReporter`.

**Purging the report queue at startup, wall-clock staleness, or queue TTL as primary replay
defence.** Startup queue purging missed batches already held in the App dispatcher and raced the
listener container (both gone with the broker); wall-clock staleness suffers from cross-host skew
(kept only as an opt-in filter); queue TTL bounds the window without preventing replay. Incarnation
fencing (`ReportMessage.targetEpoch`) closes the replay deterministically. Owner: `ReportConsumer`,
`DefaultKeyReporter`.

**Four separate batch-get verbs (`getAll` / `getAllLoaded` / `getAllBatch` / `getAllBatchLoaded`)
and per-key `BatchCacheLoader.reload(K)`.** _Reversed._ Splitting plain point-reader, loader,
batch-reader, and batch-loader across four verb families duplicated read plumbing and still left
N+1 soft-expired background refreshes on every batch verb. Replaced with one `getAll(Collection,
BatchCacheLoader, GetPolicy)` verb and shard-batched `BatchCacheLoader.reloadBatch(Set)`. Owner:
`Zeta`, `DefaultZeta`, `HotKeyCache`, `BatchCacheLoader`, `DefaultBackgroundRefresher`.

**App-declared Worker node ids and an explicit discovery selector.** The App carried a
`zeta.transport.discovery` enum (default `dns`), and each static `workers[]` entry declared both
`node-id` and `address`; the App keyed its routing map by the caller-typed id while Workers stamped
heartbeats and decisions with their own `zeta.worker.node-id`, and SRV discovery derived the id
from the target's first label, requiring `zeta.worker.node-id` to equal the StatefulSet pod name.
A single-character mismatch connected, exchanged heartbeats and never failed startup, yet
`GrpcReportSink.publish` looked up a missing id and returned null, silently losing every report and
leaving hot keys stuck cool; static deployments also had to remember `discovery: static` or fail
startup on a missing `dns.service`. The endpoints are now addresses only (`workers[]` of
`host:port`, or `dns.service`); the shape selects discovery (both or neither fails startup), and
each connection binds the node id from the Worker's greeting heartbeat before that frame reaches the
health view, evicting a previous binding on change and refusing a duplicate id with one WARN. Owner:
`GrpcAppLinks`, `FixedWorkerDiscovery`, `DnsWorkerDiscovery`, `ZetaGrpcTransportAutoConfiguration`.

**Three default-false plane switches with transport activation derived from them.** `zeta.report.enabled`,
`zeta.sync.enabled` and `zeta.decision.enabled` each defaulted to `false`, and the transport
activated only when one was explicitly `true`; the stream dependency on the classpath was inert
unless a plane was also turned on. Joining a cluster therefore required endpoint configuration plus
three coordinated switches, and omitting one left that plane silently unwired while the App started
normally — a forgotten `report.enabled` meant no counts reached the Worker and hot keys stayed
cool with nothing in the log. `zeta.cluster.enabled` is now the single opt-in gate for all three
planes and the transport, with each plane's tri-state `enabled` overriding that default when partial
composition is wanted. Owner: `ZetaClusterAutoConfiguration`, `ZetaGrpcTransportAutoConfiguration`,
`ZetaReportProperties`, `CacheSyncProperties`, `DecisionProperties`.

## Worker Detection, Cooling and Decision Delivery

**A policy cache for the accepted ledger.** `Caffeine` with `maximumSize` and a state-dependent
`Expiry` held the per-key wire records. Both facts it expressed were right — the cap for a COOL lost
at queue saturation, the state-dependent retention — but the _order_ it evicted in was not its to
choose: W-TinyLFU ranks by recency and a frequency sketch, and a key that stays hot for hours under
`COOL_FOR_LOW_QPS` produces no lookups at all, so a wave of short-lived COOL keys evicted precisely
the record proving the cluster had been told HOT. The ledger is now two insertion-ordered tiers owned
by the drain thread, with the cap taking the oldest COOL record first (see [Decision
delivery](worker.md#decision-delivery)). The `Expiry` was also the reason the class held a second
clock — Caffeine's own
`Ticker` over `System.nanoTime()` — for a deadline set that otherwise shares
`TimeSource.monotonicMillis()`. Owner: `WorkerBroadcaster.AcceptedStore`.

**One semaphore release per successful submission.** `submit` released the submission semaphore on
every successful offer, and the drain discarded the surplus permits at the end of each round. During a
heat wave the drain is parked between tokens (one per 2 ms at the default 500 HOT broadcasts/s), so
every offer of a decision that was neither the head nor able to invalidate one still woke it: the
round could send nothing, probed the head three times and parked again, and the report threads
contended the AQS state for permits the drain then threw away. The wait conditions are now published
in a 3-bit `wakeMask` (`WAKE_HOT`, `WAKE_COOL`, `WAKE_SUPERSEDE`, the last one for a displaced HOT
only), so a submission wakes the drain only when it supplies one of them and a burst collapses into
one wakeup (see the wake entry under decision delivery). Owner:
`DecisionDispatcher.signalIfNeeded`.

**Expiring a hot accepted record at twice the queue age.** The age bound orders decisions that are
still queued; it says nothing about how long the cluster can hold a hot key. With the record expired,
a stale HOT or an old COOL found an empty record and was re-sent: the App's version guard made the
replay harmless, but the send was wasted and the long hot episode lost its ordering and debounce
watermark. A record whose last wire state is HOT is retained until a COOL reaches the wire, a COOL
publish fails or the COOL expires; only a COOL-state record keeps the queue-age bound. The expiry
distinguishes the wire-state HOT bit from the retention bit, so a lost COOL can shorten retention
without lying about the last state that reached the transport. Owner:
`WorkerBroadcaster.AcceptedDecision`.

**Replacing a tombstone outside the admission gate.** A window sampled as `EVICTED` is already
removed, so replacing it is a new admission. Replacing it directly bypassed the soft-cap sample and
the saturation window: an admission could enter while reclaimable idle windows stayed tracked, and
a flood of such reports could grow the table without ever running the pass that would have freed
them. The tombstone now enters the same `tryAdmit` gate as a first touch. Owner:
`SlidingWindowDetector`.

**Releasing the capacity-sample lock before removing the victims.** The two-phase shape needed an
epoch to decide which sample's verdict was newest, because removals ran after the lock and two
walks could finish out of order; it also allocated an `ArrayList` of victims on every cap
admission. The single locked pass removes the ordering question and the allocation; `tryLock`
keeps the admission non-blocking, and one bounded walk bounds the hold. Owner:
`SamplingReclaimer`.

**Packing a window's slice number into its slot array.** A `ConcurrentHashMap<String, int[]>` whose
last slot holds a 32-bit slice number relative to the process origin would remove the `KeyWindow`
object — about 24 bytes per tracked key, 24 MB at the one-million-key ceiling — and one pointer
dereference per report. It buys that with an overflow horizon: a signed 32-bit relative slice spans
2^31 slices, which is 24.8 days at the 1 ms slice `WindowGeometry` accepts, so a long-running
process would wrap and read live windows as stale (or worse). Forcing slices to at least 10 ms
would stretch the horizon to 248 days, but that is a configuration restriction imposed to save
24 MB at the design's maximum cardinality, and the dereference it removes is one field read on a
path already dominated by the map lookup. `KeyWindow` stays. Owner: `SlidingWindowDetector`.

**A rolling-window QPS counter (`util.window.RollingWindow`).** It fed `@Intercept(QPS)`, which counted accesses in 10 × 100 ms buckets: a burst split across a bucket boundary could stay under the threshold, and the fixed bucket count both capped burst tolerance and spent per-key memory on sub-intervals. It was replaced by a per-key Bucket4j token bucket in `InterceptGate` (capacity = `threshold`, greedy refill) — and then the whole annotation family was removed: throttling and concurrency isolation are not a hot-key cache's job, and the "cluster threshold" was really per-instance. Owner: removed (formerly `RollingWindow`, `InterceptGate`).

**Gossiping a runtime rule snapshot, versioned by the startup wall clock.** A snapshot carried on
the heartbeat and ordered by a wall-clock timestamp lets a restart or a scale-out outrank — and
therefore overwrite — cluster-wide changes made earlier, because the fresh process's clock is
always the newest; a rolling restart then silently resets the cluster to its YAML values. Rules
stay local to each Worker (loaded from startup configuration, file-watched hot-reloads, or
authenticated local `/actuator/zeta/rules` mutations), and cross-Worker consistency is observed
through the `rulesHash` each detection endpoint reports, never negotiated or gossiped across
Workers.

**A rule subsystem (blacklist/whitelist with `ZetaBlockedException`).** No in-tree caller; the
three annotation verbs cover the declarative surface, and admission decisions belong to the
caller. A rule store, evaluator and sync protocol did not pay for themselves.

**One merged per-key state object across the window table and the HOT registry.** Tempting on
paper — one map lookup and one monitor per report instead of a window probe plus a registry entry —
and rejected on the evidence: the two tables have different shapes, lifetimes and admission
policies. The detector's entry carries its counts in a `volatile long[]` ring (one packed `long`
inline until the first slice crossing inflates it) whose slice crossing is one `VarHandle` CAS on
`lastSlice` while its adds stay lock-free; the registry entry is the lifecycle record guarded by a stripe and
linked into the timer wheel. Merging would move the detector's add under the registry's monitor,
which is the one lock the design keeps out of the report path. Owner: `SlidingWindowDetector`,
`HotKeyRegistry`.

**Per-frame `appName` and `AppIsolationFilter` (`v8` → `v9`).** _Reversed._ Previous `v8` shape:
every `TAG_REPORT`, `TAG_SYNC`, `TAG_DECISION`, `TAG_HEARTBEAT`, and `TAG_HOT_SNAPSHOT` frame carried
a nullable UTF-8 `appName` string, Workers checked `WireCodec.matchesSyncTenant` on sync relay, and
Apps ran `AppIsolationFilter` on both `SyncReceiver` and `WorkerListener` (reporting
`foreignAppDrops` and `zeta.isolation.foreign.dropped`). Concrete failure/waste: redundant bytes and
string encoding/decoding on every frame even though `GrpcWorkerServer.TenantGate` already
authenticates `x-zeta-app-name-bin` at `startCall`, plus a contract contradiction where Javadoc
claimed unlabelled peers stayed decodable while `AppIsolationFilter` dropped them. In `v9`,
`TenantGate.interceptCall` authenticates `x-zeta-app-name-bin`, `x-zeta-group-bin`, and
`x-zeta-instance-id-bin` once at `startCall` before prefetch or session open, and per-frame
`appName` / `AppIsolationFilter` / `foreignAppDrops` / `zeta.isolation.foreign.dropped` are removed.
Owner: `GrpcWorkerServer.TenantGate`, `WireCodec`, `TransportMethods`.

**Single-stage per-`SubscriptionBucket` fan-out (without permanent `DeliveryShard`s).** _Ruled out
during Phase 1 design._ Draining directly from each `SubscriptionBucket` to `Session.offer()` keeps
one `TAG_BATCH` encode per bucket, but P0 JFR (`#8`) measured `Session.write` at `~2.25–2.66 µs`
per session per outer frame on the calling thread (`~350k–440k offer()/s` cap per core). With 2,000
homogeneous pods (all `*` or all `["orders:"]`), one bucket thread leaves 15 fanout cores idle and
regresses severely vs 16-shard fan-out; it also allowed a 3-way `moveSession` race and split
`HotSnapshot` chunks across buckets. Replaced by the 2-stage `SubscriptionBucket -> DeliveryShard`
pipeline with direct single-session `HotSnapshot` bypass. Owner: `SessionRegistry`.

**Worker-side client subsetting in place of Worker pool splitting (`zeta.group`).** _Ruled out._
Subsetting connections so each App talks to only `k < W` Workers inside one pool breaks Zeta's
consistent-hash key convergence: different subsets route the same key to different Workers,
splitting sliding windows and suppressing promotions (or requiring Workers to inter-relay like a
broker). Splitting physical Worker pools via `zeta.group` (enforced fail-closed via
`x-zeta-group-bin` at `startCall`) bounds both `N` connections and `M` event rate per pool while
preserving full `N×M` unique-Worker key convergence inside each pool. Owner: `ZetaAppProperties`,
`GrpcWorkerServer.TenantGate`, `DiscoveryClientWorkerDiscovery`.

**Pure auto-derivation of `PrefixSubscription` from `KeyPolicyStore` alone.** _Ruled out._
Deriving subscriptions solely from `KeyPolicyStore` silently subscribes pure programmatic
`zeta.get("users:42", ...)`, foreground `@ZetaCached(key=...)`, `HeatListener`, and `SyncListener`
Apps to `∅` (or misses ad-hoc keys alongside registered patterns), dropping HOT/COOL decisions and
cross-node invalidations until hard TTL expiry. Replaced by `SubscriptionMode` (`AUTO` default with
bounded static analysis, custom-listener wildcard safety, and durable `ClientResponseObserver`
escalation; `STRICT`; `ALL`). Owner: `SubscriptionMode`, `SubscriptionTracker`, `GrpcTransport`.

**Micro-batching decisions into one frame.** _Partially superseded at the transport layer._ Replacing
`WorkerDecision` with a key-less decision-layer batch remains ruled out (the per-decision
`DecisionStamp.version >=` guard, `DecisionDispatcher` accounting, and supersede checks stay per
key). However, P0 real-socket profiling (`docs/design/transport-and-reporting.md`) showed `0ms`
transport drain kept `AvgBatch` at `1.00–2.95` and saturated `~8.4–9.8` cores in
`NettyServerStream$Sink.writeFrame` / `unpark` / `WEPoll.wakeup` (`ByteWriter` was only `1.76%`).
Transport-level `TAG_BATCH` micro-batching inside `SubscriptionBucket` (`zeta.transport.batch-linger`,
default `2ms`, bypassing heartbeat/snapshot/direct sends) captures batching gains while keeping the
decision layer per-key. Owner: `SessionRegistry`, `TransportProperties`.

**Repeating a COOL to improve its odds.** A chained COOL repeat (first repeat scheduled on send,
each fired step scheduling the next, stopping when a newer decision supersedes the key) was the
delivery guarantee against a lost demotion: a dropped COOL leaves a cluster `HeatLease` active
(keeping cluster-triggered prewarm and `KeepWarm` armed, though entry TTLs remain caller-owned),
while a dropped HOT self-heals on the next promotion. Measuring it against the machinery — a
scheduler task per live episode, a suppression check against the broadcaster's accepted record,
and a re-promotion hook to cancel the chain — the existing backstops were cheaper: reconnect
snapshot difference checks, lease-table eviction, and Worker restart incarnation death. A
mass-cooling wave also turned the chain into load: 20k COOLs within one scan queued 80k delayed
tasks, each live for up to two minutes even after its key re-heated. Removed; the pipeline is one
send per decision (see [Decision delivery](worker.md#decision-delivery)). Owner: `WorkerBroadcaster`.

**Leaving a dropped HOT's seat held.** The previous fire-and-forget contract stopped at the
dispatcher: a HOT that expired, failed to publish, or was discarded at shutdown left its registry
entry in place, on the assumption that a HOT self-heals on the next promotion. It does not under
`COOL_FOR_LOW_QPS`: the entry's window stays above the cool band, every cooling check re-arms it,
and the already-hot fast path suppresses the next promotion, so the seat leaks until the cap fills
and detection silently stops. The replacement is not a retry — it is a synchronous hand-back of a
promotion that never reached any App, identity-guarded by the entry's `version`; a delivered HOT that
was reported as failed converges through the next report's newer version. Owner:
`DecisionDispatcher`, `HotKeyRegistry`.

**A parallel `lastAccessTime` map beside the detector's window map.** The timestamp lived in its
own map, so `addCount`'s timestamp write and `evictStale`'s removal shared no lock: the evictor
needed a conditional timestamp-remove plus an orphan sweep for a timestamp whose window it had
already dropped, and a reordered pair could still lose an add — the counts landed on a window no
reader could see. Keeping the timestamp in the same `KeyWindow` entry lets both operations
coordinate through one `VarHandle` CAS on `lastSlice` (no monitor): a removal that wins leaves the
add to re-create a fresh window, and an add that wins fails
the evictor's re-check. The sweep also drops its `ArrayList` candidate snapshot —
`ConcurrentHashMap.forEach` is weakly consistent and its `compute` may remove, so one in-place pass
is safe. Owner: `SlidingWindowDetector`.

**Packing `HE.wheelState` into an existing word, or storing its timestamps as `int`
offsets.** Neither saves memory. The layout is one cache line — 12-byte header, the `int` state
filling the alignment gap, four `long`s and four references — and removing the `int` would leave
the same padding, not shrink the entry; `wheelState` is also guarded by the wheel lock while
`nextCheckAt` is guarded by a registry stripe, so folding them into one word would join two lock
domains. An `int`-millisecond offset from `promotedAt` overflows after `2^31 - 1 ms` (about
24.85 days), which a long-lived hot key reaches routinely. The torn two-read check in
`needsRepair` is fixed by loading `wheelState` into a local; that is the whole consistency benefit
packing would buy, without joining the wheel and stripe domains. Owner: `HE`, `TimerWheel`,
`HotKeyRegistry.needsRepair`.

**A `-1` tombstone for `KeyWindow.lastSlice`.** A sentinel of `-1` collides with real negative
monotonic coordinates (a negative `nanoTime` origin or shifted test clock). The absorbing tombstone
is `Long.MIN_VALUE`, updated via `VarHandle` CAS on `lastSlice` (no entry monitor): it lets a
slice-crossing add detect a detached window without re-entering `windows.compute`, while readers
guard it (`windowSum` returns zero; `isStale` and removal treat it as removable). The narrower
fast-path race where eviction lands between reading `lastSlice` and the slot CAS remains a
documented bounded loss. Owner: `SlidingWindowDetector`.

**Packing `AcceptedDecision`'s decision type into the version's sign bit.** Under compressed class
pointers `AcceptedDecision` is 40 bytes (12-byte header + three 8-byte `long`s for `version`,
`sentAtMs` and `updatedAtMs` + 4-byte `flags` word). The `flags` word already carries the wire
type, confirmation bit and long-retention bit, and both instants stay full `long`s so a 12.4-day
wrap cannot alias a real decision. Packing the type into `version` does not cross an object size
class (36 bytes still pads to 40, and `flags` is still needed for confirmation and retention) while
adding a bitmask on every read. Owner: `WorkerBroadcaster.AcceptedDecision`.

**A hand-written TTAS probe around `Semaphore.tryAcquire`.** `Semaphore`'s non-fair acquire already
reads `available`, subtracts `acquires` and only then attempts the CAS; wrapping it in
`availablePermits() > 0` duplicates the same volatile read and narrows the race, it does not remove
the atomic. Owner: `HotKeyRegistry`.

**Replacing the registry stripes with `synchronized (entry)`.** The stripes are not only mutual
exclusion for an existing entry; they are the lock that makes `promote`'s check-then-insert and
`cool`'s check-then-remove safe before any entry exists. Removing them would make promotion use
`putIfAbsent` and force the decision version to be allocated _after_ publication (otherwise a
promotion that stalls before the insert can mint a lower version than a cool of the previous
lifecycle and lose at every App), which turns the entry's `version` into a
post-publication volatile write. The entry's own tombstone already removes the `hotKeys.get`
identity re-check from the un-cooled evaluation path; the stripe stays for the pre-insertion
transition. Owner: `HotKeyRegistry`.

**Folding a HOT run exactly like a COOL run.** _Reversed._ The claim was that a later HOT whose
load fails needs the earlier HOT's created entry as its only fallback, so same-node HOT runs had to
stay sequential. That fallback is the resident entry, not the earlier decision: reducing the run
never evicts a value, so a later load failure still serves the entry the first HOT created. Keeping
every HOT instead ran the cluster loader and the business `onHot` three times for three versions,
and a same-batch HOT followed by a COOL prewarmed a key the COOL immediately revoked.
`WorkerListener.dispatchBatch` now keeps the last decision of a same-node run that survives the
version guard, folding the run into its two locals; mixed-node or anonymous runs stay sequential.
Owner: `WorkerListener.dispatchBatch`.

**`HE.promotionSubmitted` and the displaced-HOT bit.** The flag proved that a promotion had not
entered a queue, so a COOL that displaced it could be elided as a ghost; a late HOT also marked a
pending COOL as its displacement. It was removed: the proof is narrower than the App's state — a
locally promoted App is hot without any Worker HOT — so the elision suppressed the only demotion
signal a locally promoted or previously hot key could receive. The window is now covered by sending
the COOL, one idempotent message; a HOT dropped before the wire does not change the accepted record,
so the later COOL still travels. The cost is a wasted demote-then-promote pair in the microsecond gap
between a promotion and its submission. Owner: `DecisionDispatcher`, `WorkerBroadcaster`.

**A monitor on each `KeyWindow` for the slice advance.** _Ruled out._ `synchronized (window)` guarded
one `long` (`lastSlice`) for both the advance and the tombstone. On a hot key every report consumer
reaches the same slice boundary at once, so two threads overlap and HotSpot inflates the window's
monitor; the periodic sweep over up to a million tracked keys then takes the same monitor on every
candidate, including those a live add is refreshing. The `VarHandle` CAS expresses the same
single-writer transition, keeps the absorbing tombstone and the exactly-once seat release, and adds
no object header or inflation path. Owner: `SlidingWindowDetector.advance`,
`SlidingWindowDetector.removeIfStale`.

**Starting the Worker's wheel and drain threads from their constructors.** _Ruled out._ It made the
components runnable before the context had published the meter binder and the rest of the Worker,
could leave those threads running through a failed refresh, and left `start()` as a no-op if a
stopped instance was ever restarted (silently disabling cooling and delivery). Both components now
create their threads in `start()`, stop them once in `shutdown()`, and reject post-shutdown
restarts explicitly, which also keeps a blocked transport call from being joined twice on close.
Owner: `CoolingScheduler`, `DecisionDispatcher`.

**An atomic seat ledger bounding the window table.** `SamplingReclaimer` reserved one seat per window
before creation, released it from the tombstone CAS winner, and enforced the soft cap plus
`max(8, 1%)` as a hard limit; a pre-walk reservation protected the sampling admission, the sweep
returned its seats in batches, and a HOT key's window reserved outside the bound. It was a second
accounting of something the map already knows, and every path that could miss a release — a
publication that threw after reserving, a tombstone CAS that lost, a sweep that released an entry a
sample had already reclaimed — became a silent, permanent disagreement: the ledger drifts down and
the table refuses keys while it is below its cap, or drifts up and a "hard" bound no longer bounds
anything. The cap is now the map's own `mappingCount()`, so there is nothing to keep in step; the
overshoot is at most one entry per report thread racing the below-cap check, and those entries are
ordinary windows the next pass or sweep removes. Owner: `SamplingReclaimer`, `SlidingWindowDetector`.

**A republishable rule set.** _Reversed._ The previous startup-only shape built all bindings,
indexes, and meters once in `RuleResolver`'s constructor and dropped `RuleResolver.publish` because
no production caller republished rules at runtime. That forced operators to restart Worker pods to
tune thresholds or rotate `auth-tokens`, discarding in-memory sliding windows, bumping Worker epochs,
and severing live App streams. With `WorkerConfigReloader` (file-watched ConfigMap hot-reload) and
`ZetaWorkerEndpoint.reload` (authenticated Actuator `@WriteOperation`) now serving as production
callers, `RuleResolver.reload(RuleSet)` atomically swaps an immutable `RuleResolver.View`, skips
no-op hash matches, reuses `RuleBinding.RuleCounters` by `rule.id()`, reuses matching
`SliceTotalWindow` instances, unbinds retired rule meters via `WorkerDetectionMetrics.unbindRule`,
re-syncs the admission gate threshold, and preserves active `HOT` leases. Runtime gossip across Workers
remains ruled out (see **Gossiping a runtime rule snapshot** above). Owner: `RuleResolver`,
`WorkerConfigReloader`, `ZetaWorkerEndpoint`, `WorkerDetectionMetrics`.

**Catching and rolling back inside every mutation.** `promoteLocked`, `rearmNextProbe`,
`admitAndRecord`, `DecisionDispatcher.submit(HE)` and `abort` each caught a throw, undid a seat, a
deadline or a map entry, and rethrew. The only throw these paths can see is an allocation failure (a
new `HE`, a map node) or a defect in the same few lines, where the process is already failing — and
the rollback was itself the risk, because a partially undone promotion can release a seat twice or
leave an entry scheduled but unpublished. The registry, the window table and the dispatcher now let
the throw reach the thread boundary that owns the component, and the repair sweep re-links an entry
left unscheduled. Owner: `HotKeyRegistry`, `SlidingWindowDetector`, `DecisionDispatcher`.

**Two exception boundaries inside one report frame.** `ReportConsumer.onFrame` caught a decode
failure and `consume` caught a per-entry failure, so one frame had three boundaries counting the
transport's handler catch. The transport already logs a throwing handler and drops the frame; the
consumer's copies logged the same failure under a different level and, in the per-entry case,
silently abandoned the rest of the batch. The consumer now propagates to the one boundary that owns
the stream and its frame-drop contract. Owner: `ReportConsumer`, `GrpcWorkerServer.uplink`.

**Restarting a lifecycle-owned thread after `stop()`.** `CoolingScheduler.start` checked that the
previous owner had exited and created fresh threads; `DecisionDispatcher.start` did the same and
reset its shutdown guard and pending permits. Spring calls `start()` once per context, and the
restart path was the only reason for the alive check, the cleared thread list and the reset guard.
Both now reject a start after `shutdown()` explicitly, so an unsupported restart fails at once
instead of appending threads that the next stop would not join. Owner: `CoolingScheduler.start`,
`DecisionDispatcher.start`.

**Zeroing rotated sliding-window slots under the entry monitor.** It wrote up to `windowSize` slots
on a slow-path add and still could not distinguish a writer that stalled across the clear from a
current write; the stalled write survived and was read as traffic two rotations later. Packing the
absolute slice tag into each slot makes every write self-identifying instead. Owner:
`SlidingWindowDetector`.

**Relative-duration placement in the hierarchical timer wheel.** Choosing the coarsest level whose
span covers the remaining delay mixes a duration test with an absolute tick index, so a deadline
4095 ms out could land in the 64 ms level's current slot; the wheel then woke one level-tick later
only to cascade it, and `nextDelay` needed `peekAhead` because a coarser level could hold an earlier
deadline. XOR-prefix placement keeps every level's span strictly disjoint. Owner: `TimerWheel`.

**Storing a `TimerWheel` reference on `HE` or adding a `forced` flag to `evaluate`.** Storing the
wheel reference grew every HOT seat by 8 bytes just to save one array mask. Instead,
`CoolingScheduler` passes its own wheel through the package-private `evaluate(HE, TimerWheel)`
overload while external callers and `promote`/`abort`/`repair` resolve the wheel from the spread
hash. Owner: `HotKeyRegistry`, `CoolingWheels`, `CoolingScheduler`.

**Keeping a real `COLD` accepted record and suppressing the next COOL (pure wire-truth variant).**
Even when written only by the drain thread, a `COLD` record only proves the Worker's last sent
decision was a COOL — an App can have promoted locally after that, and a HOT that never reached
`emit` cannot prove otherwise. Suppressing the next COOL would leave that App's lease active
indefinitely until a reconnect snapshot, lease-table eviction, or Worker restart. The version
watermark and 100 ms debounce remain the only safe suppressions. Owner:
`WorkerBroadcaster.AcceptedDecision`, `WorkerBroadcaster.decide`.

## Annotations, API and Runtime

**A `cacheNull` annotation flag with a `NullValue` sentinel.** Caching a null as an internal
marker would have broken the engine-wide "null is never stored" contract for one annotation
family, leaked the sentinel into the model package and sync decoding, and made a programmatic
`zeta.get` on the same key return an opaque enum. Negative caching is a domain decision
with a TTL and a business meaning; the supported paths are a real absence value with a short TTL
or an explicit programmatic `put`, not an annotation switch. Owner: `ZetaCacheInterceptor`, `CachePlan`.

**Blanket-skipping an after-the-body invalidation when the body returned `null`, and a shape-based
exception for a `#result` dereference.** The skip avoided a `#result.id` null dereference but also
skipped every expression with its own fallback (`#result != null ? #result.id : #fallbackId`), so a
legal removal never ran. The AST-shaped tolerance that replaced it — `#result.id` was a no-op on a
null result while `'prefix:' + #result.id` threw — made the contract depend on syntax and matched
SpEL message codes inside the interceptor. The key is now evaluated by SpEL with no special case:
`#result?.id` yields a null key (a no-op removal), a plain `#result.id` on a null result fails, and a
fallback expression still runs. The after-the-body `@ZetaPut` key follows the same rule: a
result-dependent key that resolves to null skips the write, because the body's side effect already
committed. Owner: `ZetaCacheInterceptor`, `CompiledExpression`.

**The built-in timed refresh.** `Zeta.refresh().registerRefresh` scheduled a `get` tick at
`softTtl × 1.1`: every cycle recorded a phantom access, it could not express a value-only renewal,
and it duplicated scheduling and lifecycle control the caller already owns. The replacement is the
caller's own scheduler plus `refresh`. The cost is explicit: a JDK `ScheduledExecutorService`
cancels a fixed-delay chain on the first uncaught loader exception, so a scheduled refresh must
catch `Throwable` (`PeriodicScheduler` stays internal). Owner: `Zeta.refresh`.

**Pre-evaluating result-independent `@ZetaPut` TTLs before the body.** _Reversed._ Previously,
permanent synced writes were forbidden so a synced dynamic hard TTL had to be evaluated before the
body, and `CachePlan.Ttl.evaluate` degraded other runtime failures to the configured default. Now
permanent synced writes are legal over value-less invalidation (`INVALIDATE`),
`CachePlan.Ttl.evaluate` throws on negative, non-integral, or out-of-range dynamic values rather
than silently degrading, and no `@ZetaPut` TTL is pre-evaluated before the body — evaluating before
the body spent a SpEL context and evaluation on writes whose body returned `null` or whose `unless`
vetoed the value, and bound result-independent TTLs to pre-body mutable state.
`ZetaCacheInterceptor.store` evaluates write TTLs once in the shared post-body context only when a
value will actually be stored. Owner: `ZetaCacheInterceptor.store`, `CachePlan.Write`,
`CachePlan.Ttl`.

**Allowing a business parameter to shadow a different argument's `#pN`/`#aN`.** A parameter named
`p0` at index 1 would overwrite the generated positional slot in `ParameterBindings`, so the key
fast path and the SpEL lookup would disagree. Writing the aliases last only fixed the in-range
case: on `find(String p1)` — one parameter, named `p1` — no alias `#p1` exists, so the discovered
name survived and `#p1` silently addressed slot 0, while the framework's own contract says an
out-of-range `#pN` fails startup. Every discovered name that parses as a positional alias is
therefore never entered in the slot table: `#pN`/`#aN` always address parameter `N`, an out-of-range
alias is rejected by the variable check with its range diagnostic, and a parameter named for its own
slot resolves identically. A method whose parameters are literally named `p1`/`p0` still resolves
those aliases positionally. Owner: `ParameterBindings.of`, `ParameterBindings`,
`CompiledExpression.argumentIndex`.

**Rejecting a parameter named `result`, `root` or `this` at resolution.** The first shape treated
all four context names alike and failed an ordinary `save(TaskResult result, String bizId)` even
when the expression only read `#bizId`. It was unnecessary: SpEL binds `#root`/`#this` ahead of the
argument table, and `ZetaEvaluationContext.lookupVariable` returns a bound `#result` before the
table, so a parameter with one of those names can never shadow the reserved binding. The key fast
path also had to learn the same rule — `ParameterBindings` omits the three context names and
`CompiledExpression.argumentIndex(variable)` returns `-1` for them — otherwise
`@ZetaPut(key = "#result")` with a parameter named `result` would have addressed the argument
instead of the body result. A parameter named `result`
is therefore legal and is reachable only through `#pN`/`#aN`; `pN`/`aN` remain reserved. Owner:
`ParameterBindings.of`, `CompiledExpression.argumentIndex`, `CachePlan.Key`.

**Relying on `MethodBasedEvaluationContext` for lazy parameter binding.** Its lazy load is
all-or-nothing: the first lookup of any name it cannot resolve runs `lazyLoadArguments`, which calls
the parameter-name discoverer again (Spring does not cache it, and `getParameters()` clones the
`Parameter` array) and writes `3N` entries into the context's variable map before the lookup
returns. A context is built per evaluation phase, so every expression that read a variable paid that
once. A bound `null` result was also indistinguishable from an unbound variable, so reading
`#result` on a null-returning method triggered the same load. `ZetaEvaluationContext` implements
`EvaluationContext` directly with shared reflective delegates and resolves a name against the plan's
precomputed `ParameterBindings` — one map read, no scan of the parameter names and no
`Method.getParameterTypes()` clone — while `#result` is a field plus a bound flag, so a lookup
allocates nothing, performs no reflection and writes no entry. `setVariable` rejects every write, so
no expression can introduce state for a later phase. The slot table is built once per plan and
shared by every expression and every call. Owner: `ZetaEvaluationContext`, `ParameterBindings`,
`CompiledExpression`, `PlanResolver`, `CachePlan.Key`.

**A vendored 550-line math utility (`FastMath`).** It bundled PELT decay tables, Murmur3
x86_32/x64_128 ports, FastRange and power-of-two alignment. Once hash bit-identity stopped being
a requirement, every remaining call site has a JDK or six-line replacement:
`Integer.highestOneBit` (alignment), `Math.exp` (decay), the inline
`(hash & 0xFFFFFFFFL) * range >>> 32` (bucket mapping) and `Hashes.mix32` (avalanche over the
cached `String.hashCode`, still used where a 32-bit mix is enough). The dependency set is unchanged — no Guava.

**A namespace encoded into the key — as a table prefix or as a length-prefixed envelope.** Three
shapes were shipped and all three are withdrawn. Per-namespace tables gave two disjoint namespaces
for one logical cache name but a mis-routing bug for keys containing `::`, plus two extra
concatenations and hashes per named hit; `name::key` had the same collision. The last shape,
`<length>:<namespace>[<body>]`, fixed the collisions: the UTF-16 length let the name end exactly
where it ended, so `users:a\u0000b` could not be read as `users:a`, two namespaces were prefix-free
by construction, and the body marker `[` kept a bare caller key (`4:shop:1`) from being read as a
namespaced one. What it bought was separation and invertibility; what it cost was the property this
library now sells. A caller had to learn `Zeta.key`/`decodeKey` to touch a key an annotation wrote,
the namespace alphabet became a reserved set (`:` and U+0000 unrepresentable in a name), the
annotation layer could not invert an arbitrary SpEL key, and one business fact had two identities —
the encoded entry and the bare one — so an invalidation written against one form missed the other
until its TTL. The whole shape is withdrawn together with its parser (`CacheKeysPolicy` keeps only
validation and log formatting) and the type-tagged body encoder. Owner: `CacheKeysPolicy`.

**Named-cache handles (`Zeta.newBuilder()` → `ZetaCache`).** Redundant option schema, one caller,
fake compile-time guarantees.

**An element filter inside `HotKeyCache`'s collection methods.** It put one key rule in two
layers, each free to drift: the facade rejected a blank single key while the engine silently
dropped a blank batch element, and nothing said which layer owned the answer. Validation is a
boundary concern (see [API surface](api-and-runtime.md#api-surface)), so `DefaultZeta` now filters every collection
argument through `CacheKeysPolicy.distinctValidKeys` and the engine assumes valid keys everywhere.
Cost:
one reference-array copy per collection call, paid once at the boundary instead of a per-element
check inside the engine's own loop.

**Falling back to SpEL for a digits-only TTL literal that overflows `long`.** The fallback assumed
SpEL could hold the number, but an unsuffixed decimal is parsed through `Integer.parseInt`, so the
result was an obscure startup parse failure instead of a clear range error. The literal is rejected
at resolution now, and a dynamic `BigInteger`/`BigDecimal` result is converted with
`longValueExact()` and throws `IllegalStateException` on overflow or a non-integral value rather
than silently clamping or keeping its low 64 bits. Owner: `CachePlan.Ttl`.

**Encoding the periodic chain's terminal states in its `current` reference.** A terminal enum
would remove the `int state`, but `TERMINATED` (executor shutdown) is not a cancellation:
`isCancelled()` must stay false for a shutdown-terminated chain whose `get()` returns `null`, not a
`CancellationException`. Collapsing both into "terminal singleton" either violates the `Future`
contract in the other direction or needs a second distinction anyway. The 2-bit code plus the
compensating cancel in `scheduleLink` already publishes cancellation and the interrupt request in
one CAS. Owner: `PeriodicChain`.

**Passing `InvalidatePolicy` into `HotKeyCache` to merge the local/remote method pairs.** This was
ruled out while the facade's `Scope.REMOTE` branch was two lines per verb and the engine's
local/remote halves had separate entry points. The duplicated branch was the failure: four facade
methods re-derived the same boolean two ways (`opts.sync()` in two, `opts.scope().remote()` in the
other two) and the separate `*Remote` methods let the two spellings drift; a Worker-only empty
batch also had an inconsistent mode-check order. The policy now travels as one validated value,
the engine owns the remote-only contract (allocate a stamp, broadcast, no local tombstone and no
sweep), and the facade only normalizes and forwards. Owner: `DefaultZeta`, `HotKeyCache`.

**A packed-state log throttle (`util.LogThrottle`).** One `AtomicLong` carried the next allowed
monotonic millisecond and a saturating tally, so every hot path emitted one WARN per 10 s window
and pushed the remaining occurrences to DEBUG with a "suppressed N" tail. It silenced exactly the
lines an incident needs, made the emitted level depend on the occurrence rate rather than on the
event, turned a log statement into a compare-and-set on a shared cache line, and owned a
`TimeSource.monotonicMillisSinceBoot` dependency that existed for no other caller. The counters
and meters already carry the true volume, so the per-occurrence lines are back: genuine failures
log at WARN/ERROR with the throwable, designed degradations and load rejections (executor
saturation, queue full, ring probe exhaustion, epoch-fenced and foreign-app drops) log at DEBUG.
The packed layout, the suppression tally, the `needsArguments` seam, the custom 60 s heartbeat
window and the monotonic-since-boot clock are gone with the class. Owner: every former call site.

**Implicit `@Bean CacheLoader<Object>` pickup (`deploymentLoader` / `clusterLoader`).**
_Reversed._ Previously an arbitrary `CacheLoader<Object>` Spring bean was picked up
implicitly as the deployment-wide cluster/fallback loader. Any unrelated `CacheLoader` bean in an
application context silently hijacked peer `REFRESH` and cold fallback loads for keys it never
owned (or caused ambiguity when multiple beans existed). Background loaders now register explicitly
through `ZetaKeyPolicyConfigurer` (`KeyPolicyRegistry.pattern(pattern, rule -> rule.loader(...))` / `KeyPolicyRegistry.fallbackLoader(...)`)
or `@ZetaCached(pattern = ...)`. Owner: `ZetaClusterAutoConfiguration`, `KeyPolicyRegistry`, `SyncContext`.

**Inferring a dynamic-TTL contract from annotations.** _Reversed._ The former
`NamespacePolicyRegistry` derived `Ttl.dynamicTtl` from `@ZetaCached` SpEL TTLs and refused
cold peer writes / prewarms with `TTL_NOT_PREWARMABLE` / `DYNAMIC_TTL`. Pattern TTLs are now
declared through `KeyPolicyRegistry` patterns or `@ZetaCached(pattern = ...)` (`KeyPolicyRegistry`),
while a resident always keeps its own stored durations. Owner: `Ttl`, `KeyPolicyRegistry`,
`SyncContext`.

**Cancelling every renewal on COOL, or none.** Both shapes are wrong: cancelling all drops a
locally hot `keepWarm = LOCAL` task, while cancelling none leaves a cluster-only key renewing after
the COOL that revoked its permission and after a dead Worker's lease was pruned. The hook cancels
only when `heatView.matches(keepWarm, key)` is false; `OFF` is the empty mask and short-circuits
without a heat probe. Owner: `CoolContext.cancelKeepWarmIfCold`, `KeepWarm.cancelIfCold`.

**Accepting an array, `Collection` or `Map` as a key.** It was shipped once as content encoding
(`aI[I:1]`, `t[...]` with sorted parts) because a container's `toString` is an identity hash:
`users:[I@1b6d3586` is the hash of one array instance on one JVM, so the same logical argument missed
on every call and after every restart, and no invalidation could name the entry. The encoding solved
that and cost a decoder, a canonical-text grammar per type, a sort rule for `Set` and `Map` so two
JVMs agreed, and a depth/ancestor walk to reject cycles. With the decoder gone the encoding has no
reader: a key is the caller's text, so a container result is refused at the call and the caller
writes the text it means (or uses `@ZetaInvalidate(keys = ...)` for a batch removal). The old failure survives as a rule
— no container is ever stringified into a key — and the machinery it needed is removed.
Owner: `CachePlan.stringifyKey`.

**Judging a refresh receiver by its erased declaration.** _Ruled out._ A receiver that did not
implement the reported method's declaring interface was still kept as the refresh target when its
class exposed a same-name, same-arity erased declaration, on the theory that the erased call is the
body the plan expects. For a Spring Data repository it is not: the receiver is `SimpleJpaRepository`,
the erased declaration is the unused base implementation, and the body is the repository proxy's
query executor. Every soft refresh therefore invoked `findById(Object)` reflectively and silently
dropped the `@Query`, `@EntityGraph` and `@Lock` the foreground call honoured, while the self-warm
loader for the same method already went through the proxy. The interceptor now replaces any
receiver that does not implement the declaring view with the proxy that does, and the reflective
call arms the cache-bypass marker so the proxy's chain runs without re-entering the read advice. A
receiver with no proxy behind it — a custom `MethodInvocation` without `getProxy()` — still serves
the refresh itself. Owner: `ZetaCacheInterceptor.resolveProxyPlan`,
`ZetaCacheInterceptor.invokeBypassingCache`.

**An implicit default key, SpEL `pattern` auto-derivation, and auto-reversing an arbitrary SpEL key.**
_Partially reversed (multi-parameter templates and `KeyDecoder` added; SpEL auto-derivation removed)._
Previously, auto-reversal was bounded to 0-argument exact keys or 1-scalar-parameter prefix keys
validated via `AnnotatedWarmLoader.probeValues` / `PlanResolver.requireInvertibleKey`, and omitting
`pattern` with a non-`INHERIT` trigger auto-derived it from invertible SpEL keys. That shape could
not auto-warm multi-parameter methods such as `CatalogService.listProducts(Long categoryId, int page)`,
could not prove delimiter unambiguity (`LocalTime` with `:`, negatives with `-`, multi-`String`
slots), and let swapped same-type SpEL args survive identical probes. `@ZetaCached` now unifies
around structured flat-key `TEMPLATE` patterns (`catalog:{categoryId}:{page}`) proven unambiguous
at startup by Meet-in-the-Middle anchor characters in `KeyTemplate`, with an explicit `KeyDecoder`
escape hatch for ambiguous or multi-`String` keys; omitting `key` when `pattern` is absent remains
refused, and an arbitrary SpEL `key` (such as `#req.userId`) is still refused for auto-reversal
unless paired with an explicit `KeyDecoder` (or bound verbatim via `ZetaKeyPolicyConfigurer`). SpEL
`pattern` auto-derivation is withdrawn so warming is always declared explicitly. Owner:
`CachePlan.Key`, `KeyTemplate`, `KeyDecoder`, `AnnotatedWarmLoader`, `ZetaKeyPolicyConfigurer`.

**Swallowing an after-the-body invalidation failure by phase alone.** _Ruled out._ The rule was that
the body already committed, so no removal failure could reach the caller. It also turned a
configuration error into a WARN: a `scope = REMOTE` invalidation in a local-only deployment, or an
unencodable key, removed nothing and reported success, leaving the entry stale for its whole TTL —
while the same mistake with `beforeInvocation = true` threw. The removal now distinguishes cause
exactly as `@ZetaPut` does: engine failures stay WARN, caller/configuration rejections propagate.
Owner: `ZetaCacheInterceptor.applyInvalidationAfterBody`, `ZetaCacheInterceptor.invalidate`.

**Snapshotting array arguments before every `zeta.get`.** _Ruled out._ It is the only safe point
when a soft window may arm a refresh, because a soft-expired hit never calls the loader. It is pure
cost when `softTtl = -1` disables every refresh: a hit cannot retain or run the loader, so the copy
buys nothing. `CachePlan.Read` now records `snapshotBeforeGet` and `snapshotOnMiss`, and the latter
copies in `load` just before `proceed()`. Owner: `CachePlan.Read.of`,
`ZetaCacheInterceptor.ReadLoader.load`.

**A separate facade view record per internal observation surface (historical).** `Zeta.Detector.localTopKeys(int)` now projects internal `TopK.Item` rows onto the public `TopKey` record so `@Internal` types never leak onto the facade API; duplicating raw internal types directly on the facade is ruled out by `noInternalLeakOnPublicApi`. Owner: `DefaultZeta`, `TopK`, `TopKey`.

**Splitting `CacheLoader` into a local loader (with admission) and a cluster loader (without).**
Admission is not a data-source property, so the split would codify the bypass instead of closing it;
and both planes must read one loader because a second data source would let a peer write land with a
value the read path would never have produced, breaking version comparison. Owner: `CacheLoader`,
`HotKeyCache`.

**A separate atomic or lock for `PeriodicChain`'s cancel/interrupt pair.** Three booleans plus a
monitor was more state and more acquisition for a transition that happens once per chain. Packing
`ACTIVE`, `TERMINATED`, `CANCELLED_NO_INTERRUPT` and `CANCELLED_INTERRUPT` into one 2-bit volatile
`int` mutated by a `VarHandle` CAS publishes cancellation and interrupt intent together without a
monitor. Owner: `PeriodicChain`.

**A separate `RingManager` wrapper and the SRE adaptive limiter (`SreRateLimiter`).** `RingManager`
was absorbed into `ConsistentHashRing` to avoid a single-implementation manager layer, and
`SreRateLimiter` was removed in favor of bounded queues and explicit backpressure. Owner:
`ConsistentHashRing`.
