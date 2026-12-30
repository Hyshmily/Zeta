# Sync, Versioning & Ordering

[← Design Decisions Index](../design-decisions.md)

Hybrid logical stamps, version comparison, cross-instance sync messages, deduplication lifecycle, and ordered buffering (`common/util/version`, `common/util/clock`, `common/sync`).

## Contents

- [Version stamps](#version-stamps)
- [Version comparison](#version-comparison)
- [Sync messages](#sync-messages)
  - [Wire types, priority and clear semantics](#wire-types-priority-and-clear-semantics)
  - [Peer refresh, isolation and error handling](#peer-refresh-isolation-and-error-handling)
  - [Sync policy API and event model](#sync-policy-api-and-event-model)
- [Dedup lifecycle](#dedup-lifecycle)
- [Buffering and ordering](#buffering-and-ordering)

## Version stamps

**One space: positive, monotone, node-local.** `dataVersion` comes from `StampClock`; one CAS
returns a value strictly above the previous stamp and never below the current wall-clock window.
Sequence overflow rolls the stamp into the next millisecond arithmetically instead of blocking, so
allocation has no clock-tick ceiling and never waits for the physical clock. At the very end of the
41-bit timestamp field — a 2094 problem, or a clock poisoned near that boundary — allocation
refuses with `IllegalStateException` instead of shifting the sign bit: one silently negative
version would be persisted and propagated cluster-wide, and a 63-bit positive space cannot offer
"unbounded allocation", "always positive" and "strictly increasing" at once. The bit layout is the
shared stamp layout (`1|41|2|8|12`, custom epoch), used for `dataVersion` values, so every version
compares numerically and decodes with `StampClock.timestampOf`. Message trace IDs are time-sortable
but order nothing, so they are minted from the cached `TimeSource` wall clock instead of the stamp
clock: a send never pays a CAS against the shared data-version clock and never burns a sequence of the
4096/ms window, which would compound the cross-node ratchet documented below.

**The nodeId-above-sequence layout is kept despite the cross-node window cost.** With the node id
above the sequence, a lower-id node that observes a higher-id peer's same-millisecond stamp
cannot sort above it in that window and rolls one millisecond forward — under sustained
bidirectional write storms the logical clock outruns physical time at roughly one millisecond per
raced write. Swapping the layout (`ts|seq|node`) would erase the ratchet, but it also erases the
property `nextStamps(count)` depends on: one CAS reserving a contiguous integer range
`[base, base + count − 1]` with the node bits constant across the block. The batched-invalidation
reservation is a correctness mechanism; the ratchet is a latency-and-skew tax that only binds
above roughly a thousand cross-node round trips per second, is bounded by the forward-drift
guard, and is now visible on the skew gauge. `base` expresses the whole choice as one
arithmetic tail: the target window is `max(floor timestamp, now)`, the block starts at
`max(ownBase, cur + 1)`, and a block that would cross the sequence ceiling moves to the next
millisecond. `ownBase` is always rebuilt from this clock's node bits, never from the floor's, so a
peer's identity can never be minted into this node's stamp. Owner: `MonotonicStampClock.base`.

**A local write is authoritative at its stamp, not over later ones.** `putLocal` allocates a
stamp and then competes in the same `compute` as every other write: it refuses to store when an
invalidation tombstone already outranks that stamp, or when a strictly newer resident exists. A
write descheduled between allocation and apply is causally older than a concurrent write and must
not rewind it — "local" describes the broadcast scope, not an ordering privilege.

**Node identity is configured, not just random.** The 22 low bits split into a 10-bit node id and
a 12-bit sequence, and a fresh window restarts the sequence at 0. Two nodes that resolve to the
same node id therefore mint identical stamps whenever they write in the same millisecond;
`shouldSkipValueWrite` reads equality as "already current" and skips both directions, so neither
peer applies the other's write until a later millisecond or TTL expiry. The default derives the
node id as a stable CRC32 hash of the instance id and logs it once when resolved;
`zeta.cluster.node-id` (`0..1023`) makes the identity explicit and unique per instance. Every sync
message carries the sender's id in `originNodeId`, letting the receiver detect a shared id and heal
itself (next entry). `NodeIdentity` is a per-context `final class` Bean (`resolve(...)`) holding
an immutable `instanceId()` and a `volatile long nodeId()` (updated in place by `reassignNodeId(long)`
on collision heal), so session naming, message origins and stamp allocation all read the same
context-scoped identity without any JVM-global static override. The process-wide `getJvmId()` is
exposure-only — no stamp or trace ID embeds it.
Owners: `NodeIdentity`, `CacheSyncPublisher`, `SyncReceiver`.

**A node-id collision is healed by the observer, and the heal is written into both the holder and
the clock.** `SyncReceiver` keeps a 1024-bit bitmap of observed peer node ids (read lock-free
on the steady path, setting a bit only on first sighting). When a decoded frame's `originNodeId`
equals this instance's own, `detectNodeIdCollision` raises the collision meter, re-checks under one
lock (so a concurrent frame cannot move the instance twice), picks an id the bitmap marks free,
writes it into `NodeIdentity` and `MonotonicStampClock` together, and logs the WARN outside the
lock. Updating only the holder leaves the clock minting the colliding low bits — the process keeps
issuing stamps the peer's equal-version guard discards, which is exactly the failure the heal exists
to end. The heal is unconditional; nothing arbitrates which side yields. `NodeIdentity` alone is
the wrong place to read the id from on the stamp path and `StampClock` alone is the wrong place to
read it from for session/origin identity, which is why both are written and why the choice lives in
one place. Owners: `SyncReceiver`, `NodeIdentity`, `MonotonicStampClock`.

_Known boundary:_ the 10-bit birthday bound makes a colliding pair the normal state above ~38
instances (50% chance of one pair at 38), and widening the field is not the fix: the threshold
scales as √N, so two extra node bits move it to 54 and cost half the 4096/ms sequence window. The
heal is also not free — it costs one frame of divergence plus a WARN, and it dies with the process,
so a fleet that restarts often re-heals the same pair on every boot. The answer is a unique id per
instance (`zeta.cluster.node-id`), which removes the collision instead of compensating for it.

**The clock merges observed stamps, within a forward-drift bound — and reports acceptance.**
`observe(stamp)` raises a local floor to the highest accepted stamp and returns whether the stamp
was accepted. Without the merge, a node whose wall clock lags loses every conflict permanently.
The merge is bounded by the internal forward-drift guard (`60s` default)
(default 60s): a stamp that leads local physical time by more than that is refused (DEBUG line) and does not raise the floor. This is the anti-drift rule mature HLC implementations apply
(uhlc defaults to 500 ms); Zeta's bound is looser because its LWW contract already tolerates
bounded skew, and the guard targets broken clocks rather than ordinary NTP drift.

The refusal is a contract the receiver must honour, not a silent no-op. A refused stamp is by
definition above every stamp this node will mint until wall time catches up, so persisting it as
a `dataVersion` blinds every later local write to that key — the version guard rejects each one
for the whole lead duration. The sync receiver therefore re-stamps a refused message with a
freshly allocated local stamp when the mutation is **applied**, not when it is consumed: the
listener (`SyncReceiver`) only merges the observed stamp, and `SyncContext`
allocates the replacement on the per-key serialized dispatcher after `Batch.reduce`. The
replacement is cached per peer version for a short bounded window: the same message forwarded by
every Worker maps to one local stamp, so the second copy cannot mint a higher stamp and overwrite a
local write that landed after the first copy applied. A
consumer-thread allocation can invert two same-key messages: thread A allocates the lower stamp
for v2 and is preempted before `submit`, thread B allocates the higher stamp for v1 and submits
first, and the dispatcher applies v1 at the higher stamp and drops the newer v2 as stale — the
old value survives until the next write or TTL. Deferring the allocation makes the replacement
order equal the apply order, so the mutation the key applies last always holds the highest local
stamp. The reduction still compares the peer versions, so a covered message never allocates; a
refused clear batch resolves only its surviving watermarks. The mutation still applies, the
ordering claim against a broken-clock peer degrades to dispatcher arrival order (the only order
left), and the node's monotonicity invariant holds end to end. The skew gauge samples the newest
refused outlier for a bounded retention window (60 s): a single corrupt future stamp must be
visible to the operator without pinning the gauge at a multi-year lead long after the peer stopped
sending. The previous all-time maximum made one bad message a permanent alert; accepted stamps
still feed the gauge through the local floor.

**Batched allocation reserves one contiguous block.** `StampClock.nextStamps(count)` reserves
`[base, base + count − 1]` with a single CAS and returns the base. No concurrent allocation —
single or range — can land inside the block, so a concurrent single write is ordered against a
whole batch at once: its stamp is either older than every batch stamp or newer than every batch
stamp, never interleaved between two of the batch's keys. That is what closes the partial-apply
window a per-key allocation chain left open when a single write raced a batched invalidation
(owner: `HotKeyCache.executeBatchInvalidate`). The range must fit one
sequence window (`MAX_ATOMIC_RANGE` = 4096, the layout's 12-bit sequence field, node bits constant
across the block — this keeps the block disjoint from every other node's window); callers chunk by
that bound, and a wire batch (`MAX_BATCH_ENTRIES` = 1000) always fits one call. Count outside
`[1, MAX_ATOMIC_RANGE]` is rejected — a silent clamp would break the exclusive-reservation
guarantee the caller relies on.

A batch **read** does not reserve a block: each key takes its stamp inside its own load. The block
belongs to a batch the caller applies as one decision (an invalidation set, a `putAll` snapshot),
where interleaving would split the decision. A read has no such decision — its stamps only have to
be newer than any invalidation that preceded the load, and a block reserved before the reads start
gave a key a stamp minted ahead of a concurrent invalidation, so a value read after that
invalidation was refused write-back as stale and the key missed L1 with the data already in hand.
Reserving it also allocated a `HashMap` entry and a boxed `Long` per key, most of them for keys that
became followers or were never loaded. Owner: `HotKeyCache.loadAndCache` (batch).

**A stamp clock is not a duration clock, and a deadline is not a stamp.** Versions use the
wall-clock-derived, merged clock. Absolute TTL deadlines (`hardExpireAtMs` / `softExpireAtMs`) are
minted and judged on the monotonic axis: `TtlPolicy.hardExpireAt` / `softExpireAt` take their
sample from `TimeSource.monotonicMillis()`, and `isLogicallyExpired` / `isSoftExpired` compare
against the same axis. A deadline never leaves the node that minted it — entries are process-local,
`SyncEvent` carries `(id, key, type, version)` and no deadline, and nothing persists an
entry — so the wall clock buys TTL nothing. Keeping the two axes separate is what stops a
stamp-space rollback from rewriting entry lifetimes and a clock step from reordering versions.
`EntryView` keeps those monotonic instants (`softExpireAtMs` / `hardExpireAtMs`) private and exposes
relative remaining lifetimes (`remainingHard()`, `remainingSoft()`) computed against
`TimeSource.monotonicMillis()` plus status predicates (`isLive()`, `isFresh()`, `isStale()`,
`hasSoftTtl()`, `isPermanent()`, `isSoftExpired()`, `isHardExpired()`): exposing raw monotonic deadlines
invited callers to subtract them from wall-clock `System.currentTimeMillis()`, producing bogus
negative or multi-decade durations whenever the monotonic axis differed from the Unix epoch. Owner:
`TtlPolicy`, `ZetaAutoConfiguration.remainingHardTtlNanos`, `EntryView`,
`EntryLifecycle.evictIfExpired`.

**The cached wall clock is monotonic and bounded.** `TimeSource` refreshes the wall clock on a 5 ms
daemon tick. A backward step never moves the cached value (a stamp window stays non-negative), and a
forward leap larger than the elapsed real time plus a 5 s tolerance is refused and slewed at twice
real-time rate until it reaches the wall clock. Without that bound, a transient bad leap that NTP
later reverts pins the cached clock in the future for the length of the leap, and every stamp and
trace ID minted in the window carries the bogus future; without the >1× rate, a genuine
step (VM resume, a first NTP correction) leaves the cache permanently behind the wall clock — the
slew advances exactly as fast as the gap grows, so it never closes. The rate is capped at the wall
clock itself, so a bogus leap still costs at most twice the seconds it lasts before NTP reverts it. Reads during the restart backoff keep the same
monotonic floor, and the ticker is reference-counted per application context — it stops only when
the last context in the JVM is destroyed, because the clock is JVM-global and one context teardown
must not degrade the others to a native clock read per call.

**The ticker state lives in the sign of the cached value.** Epoch milliseconds are positive, so
`currentMillis > 0` is the running state, `0` is the frozen virtual-clock sentinel (reads answer
`frozenWallMs`/`frozenMonoMs`), and `~currentMillis` is the stopped state's raw monotonic floor. A
running read is therefore one volatile load and no second offset read; the stopped fallback adds
the shared elapsed slew budget to `max(floor, System.currentTimeMillis())`. `start()` and
`stopTicker()` encode the transition under the class monitor; the ticker publishes each tick with a
CAS, so a tick that raced a stop fails instead of resurrecting the running sign. Both
`publishRunning()` and the ticker clamp the published value to at least `1`, so a synthetic value
cannot flip the sign and make the ticker exit on its next iteration. A lifecycle owner registered
while the clock is frozen starts the ticker on `unfreeze()`, so the owner never inherits a stopped
clock. `publishRunning()` and `publishStopped()` publish through a `compareAndExchange` loop that
only ever moves the raw floor forward, so a start/stop or backoff recovery cannot overwrite a
larger value a concurrent ticker or fallback just CAS-ed in and push stamps backwards. Owner:
`TimeSource.publishRunning`, `TimeSource.publishStopped`.

**An interrupted ticker re-arms in place; the stop join runs outside the monitor.** An unexpected
interrupt of the ticker's sleep is transient — the thread is alive — so it marks the clock stopped
(readers fall back to the wall clock), waits the restart backoff and republishes the running sign on
the same thread instead of destroying and recreating an OS thread. The ownership check happens
before the backoff: `markStopped()` returns `false` when `clockThread` is no longer this thread, and
both `resumeAfterBackoff()` and `restartWithBackoff()` return immediately in that case. Before that
return, a `stopTicker()` that cleared the slot (or a replacement `start()`) let the superseded
ticker sleep a full second in `resumeAfterBackoff()` even though `markStopped()` had only no-op'd;
`stopTicker()`'s `join(200)` then burned its full timeout. Conversely, `stopTicker()` performs the
state transition under the class monitor but the
interrupt and the bounded `join(200)` outside it: a ticker entering `markStopped()` while the
joiner holds the monitor would otherwise stall the joiner for the whole timeout. `start()` treats
an installed `clockThread` as "a ticker already owns the slot", so a registration arriving during
the backoff does not create a second OS thread; the dying ticker re-arms itself, and the exception
path clears the slot before starting its replacement. Thread creation, handler installation, slot
assignment, `publishRunning()` and `start()` share one try: a throwable before the thread was
installed resets the slot and the stopped sign, so a failed start cannot leave a positive cached
value with no ticker and freeze every read. The lifecycle owner count is incremented
and `start()` is invoked in one monitor section (the increment and start cannot interleave with a
teardown), and the count is decremented under the monitor with the stop re-checked against it, so
a context registering during another's teardown keeps the ticker alive. Owner: `TimeSource`.

**Read-path stamps are taken before the value read.** A pre-read stamp is a lower bound ("this
value is at least as new as this instant"), so any write allocated after the load began outranks
it. A post-read stamp is an upper bound and would pin an over-stamped entry until its TTL.

**`0` means unknown and makes the weakest claim.** It is not "version zero". An entry with no
stamp accepts any real stamp; an incoming message with a non-positive stamp is dropped, because
a missing header must never be read as "version 0" and applied over real data.

**`DecisionStamp.version` is a separate space.** A per-Worker `AtomicLong`, allocated at the
transition inside `HotKeyRegistry`'s per-key lock, not at send time, so version order is transition
order and a failed send still burns a version (the sequence has holes). It is never compared with
`dataVersion`.

**The stopped-state clock shares one slew budget.** `TimeSource` measures the fallback advance from
a single monotonic anchor (`lastFallbackNanos`) and caps it at twice the elapsed time; a successful
advance publishes the new floor with a CAS and only then moves the anchor, and `publishRunning` /
`publishStopped` re-anchor so a stopped interval is not granted as elapsed time. The failure this
closes: every fallback caller compared the wall clock against the same stale floor and granted
itself a fresh 2x step, so sixteen concurrent threads produced a 32x ramp (a TTL looked already
expired), and a slower writer could publish a floor below another's, moving the clock backwards.
Owner: `TimeSource.fallbackCurrentTimeMillis`, `advanceRawFloor`.

## Version comparison

**Two policies over one numeric rule.** `VersionGuard` owns every comparison.

Data plane (absent → accept; incoming is positive — the wire boundary dropped every non-positive
stamp; resident `<= 0` → accept; otherwise numeric):

- `shouldSkipValueWrite`: `resident >= incoming` skips. Used by local writes, the load/populate
  store guard, and peer value writes (`REFRESH`), where equality means "already current" and
  prevents redeliveries from re-fetching the source or extending TTLs.
- `shouldSkipRemoval`: `resident > incoming` skips. Used by `INVALIDATE` and clear sweeps, where
  a removal at the same version outranks a value write (`SyncType.priority()`) and must still
  remove an entry stamped at the exact clear version.

**A refresh applies against its creation-time snapshot, never against the incoming stamp.**
`DefaultBackgroundRefresher.RefreshTicket.settleLoaded` accepts a refresh when the resident entry's
`dataVersion` is not strictly above the ticket's snapshot; the comparison baseline is the value
read when the refresh was registered, not the stamp the loader returned. An incoming-stamp
comparison is wrong in both directions. With no concurrent write the resident stamp equals the
incoming stamp, so an equal-skip rule (`shouldSkipValueWrite`) discards every ordinary refresh: the
soft window is never extended, every soft-expired read re-arms another refresh, and
stale-while-revalidate degrades into a blocking reload per read during the whole hard TTL. With
equal-apply (`shouldSkipRemoval`), a stamp sampled after a concurrent writer re-applies the
stale value over the writer's fresh entry. Only the creation-time snapshot distinguishes
"nothing changed" from "a newer write landed in flight", so an ordinary refresh extends the TTLs
while a concurrent writer's value survives. Owner: `DefaultBackgroundRefresher.RefreshTicket.settleLoaded`,
`DefaultBackgroundRefresher.dispatchTicket`.

The cache-level pre-check reads through `the quiet probe`, not `Cache.getIfPresent`: a
sync-plane first pass is not a caller read, so it must not record a hit/miss, promote the key in
Caffeine's access-order queue, or feed the frequency sketch that decides eviction. The entry-level
overload is called directly, with no capturing predicate.
REFRESH skips the pre-check when the key's resolved policy declares no background loader: there is no
loader I/O to avoid,
and the fallback's compute applies the same version guard inside the bin lock. The decision plane
never touches an L1 entry, so a Worker broadcast cannot inflate the caller statistics or mark a
cold key as recently used in TinyLFU.

Decision plane (`shouldSkipForWorker`, the one guard for both HOT and COOL): absent → accept;
a missing/blank node id on either side → accept on arrival (an anonymous decision is not provably
from the same Worker, so epoch and version are incomparable); different `nodeId` → accept on
arrival (cross-Worker versions are incomparable); same node,
higher epoch → accept (restart); same node, lower epoch → skip (stale incarnation); same node
and epoch → skip when `resident stamp.version() >= incoming`. A non-positive `version` is
unorderable and is dropped at the frame decoder (`WireCodec.decodeDecision`), before the key is
read and before the dispatcher: a
malformed broadcast must never reach the "different node" acceptance path and create or overwrite a
decision. The guard therefore assumes a positive incoming stamp and does not re-check it; the
public entry points do reject a null stamp up front, so an absent resident cannot silently make the
contract depend on whether a resident happens to exist. An equal same-node/same-epoch decision is
skipped for both kinds: the lease table stores the latest decision stamp, so a replay is already
represented and re-applying it would only duplicate the business callback. The earlier per-entry
`NORMAL`/`HOT`/`COOL` state needed a HOT-only exception — a local transition kept the stamp, so an
equal HOT had to re-promote the entry instead of being skipped forever — and that exception
disappeared with the entry state.

**Cross-Worker order is arrival order.** Epoch and `DecisionStamp.version` are per-Worker counters
(epoch is seeded from that Worker's wall clock at boot, `version` starts at 0), so they
are not comparable across Workers. Comparing them across Workers silences a surviving Worker
after a rolling restart — the restarted Worker stamps a higher epoch, and every later decision
from an older-epoch Worker is dropped until the newer Worker's lease ends. The owning Worker
re-broadcasts its decision, so a stale out-of-order decision is corrected by the next broadcast.
**The ghost-COOL guard is COOL-only and lives in `HeatDirectory.isStaleCrossNodeCool`**: it
applies only to COOL decisions, and it drops a cross-Worker COOL aimed at a live resident (a HOT
lease or another owner's COOL tombstone) whose owner is still the **current, alive incarnation**
(`isCurrentIncarnation(owner, lease.stamp().epoch())` — the same probe
`HeatDirectory.isClusterHot` uses) while
the ring still routes the key to that owner. The ring is reconciled from that health view in the
lock-free pre-check before the ownership probe: a published snapshot that predates the heartbeat
making the owner live would still route to the old owner and bypass the guard while a new Worker
joins. The re-check inside the entry compute never rebuilds — a health-view walk under Caffeine's
bin lock would serialize every key in that bin behind it — so an owner still absent from the
published snapshot there fails open and the COOL applies. It fails open on any missing signal and
never touches a value decision, so it cannot reintroduce the "mute the survivor" failure it
complements. A restarted owner no longer protects the previous incarnation's HOT: the COOL applies
and revokes the lease.

Owner: `VersionGuard`, `HeatDirectory`.

## Sync messages

### Wire types, priority and clear semantics

**A clear run sweeps only on the watermark it actually advanced.** `SyncContext.applyClearRun`
records the table watermark and each prefix watermark and keeps the ones that advanced; events
covered by a concurrent local clear or by a wider prefix receive the terminal skip callback and do
not sweep. Failure it prevents: the run recorded its watermarks and discarded the answers, so a
`clearAll()` racing on another thread could have advanced the table stamp past the batch while the
batch still killed every SingleFlight load started after it, swept the table again and fired
`afterClear` for a clear that never happened — besides overriding the hook contract, the kill
aborted legitimate in-flight loads. The batch also built its `afterClear` event list from the peer
stamps instead of the applied ones, so a batch carrying `INVALIDATE_ALL(v12)` and
`INVALIDATE_PREFIX(v10)` reported v10 to hooks that guard subsequent fills at v12. Owner:
`SyncContext.applyClearRun`.

**A fallback clear that cannot be submitted releases the drain flag.** `SyncContext.submitFallbackSweep`
catches `RejectedExecutionException` (runs inline) and every other `RuntimeException`/`Error`
(resets `fallbackSweepRunning` and rethrows), and both the initial request and the drain's abnormal
exit resubmission go through it. Failure it prevents: any other submission failure left the flag set
forever, so every later refused clear only merged into `pendingFallbackPrefixes` — a map that then
grew without bound while no sweep was ever scheduled, and the table never observed the recorded
watermarks' effect. Owner: `SyncContext.dispatchClearFallback`, `SyncContext.drainFallbackSweep`,
`SyncContext.submitFallbackSweep`.

**Four business operations, six wire frames.** `SyncType` defines the four operations visible to
`SyncPolicy` and `SyncListener`; `INVALIDATE_BATCH` and `REFRESH_BATCH` are wire-only framing
carriers unpacked into per-key `INVALIDATE` / `REFRESH` events by `WireCodec.decodeSync`.

| Wire frame          | Carries                         | Sent when                                       | Receiver effect                                                           |
| ------------------- | ------------------------------- | ----------------------------------------------- | ------------------------------------------------------------------------- |
| `REFRESH`           | key, version                    | single-key synced refresh                       | reload a resident (or prewarm-eligible cold key), else guarded invalidate |
| `REFRESH_BATCH`     | up to 1000 (key, version) pairs | multi-key refresh (`broadcastRefreshBatch`)     | unpacked into per-key `REFRESH` events on the ordered dispatcher          |
| `INVALIDATE`        | key, version                    | invalidation                                    | version-guarded removal                                                   |
| `INVALIDATE_BATCH`  | up to 1000 (key, version) pairs | collection invalidation / coalesced invalidates | unpacked into per-key `INVALIDATE` events on the ordered dispatcher       |
| `INVALIDATE_ALL`    | clear stamp                     | `clearAll()`                                    | sweep entries at or below the stamp + watermark                           |
| `INVALIDATE_PREFIX` | key prefix, clear stamp         | a scoped prefix clear received from a peer      | sweep entries under the prefix + scoped watermark                         |

**The type is decoded once into `SyncType`.** The frame's type byte becomes an enum inside
`WireCodec`, before a listener sees the message; self-ignore, clear-family and jitter requirements
are predicates on that enum, so the listener, the dispatcher and the handler never re-compare a
value. An unknown type, a non-positive version or a self-origin frame is dropped in the decoder and
never enters the collision probe, the body decode or the ordered dispatcher. When `selfInstance` is
ASCII, `WireCodec.decodeSync` compares the raw origin bytes directly via
`matchesAsciiNullableString` before allocating a `String`, avoiding per-echo `String` garbage on
large-bucket `exclude = null` `TAG_BATCH` relays; otherwise the origin instance is read once per
delivery and shared by the self-filter and the node-id collision diagnostic. Owner: `SyncType`,
`WireCodec`, `ByteReader`, `SyncReceiver`.

**The decision plane uses the same decoded-type shape, keeping `DecisionKind` pure domain.**
`WorkerDecision(id, key, stamp)` carries one `DecisionStamp(version, nodeId, epoch, kind)`, where
`DecisionKind` (`HOT`, `COOL`) is parsed once from the header and is the only operation field; a
second type field could disagree with the lease it describes. `DecisionKind` carries no wire codes or
dispatcher methods (`isControl()`, `needsJitter()`): `WireCodec` owns the explicit one-byte codes
(`DECISION_WIRE_HOT = 1`, `DECISION_WIRE_COOL = 2`, independent of enum ordinal order), and
`WorkerListener.onFrame` owns dispatcher routing (`decision.isCool() ?
dispatcher.submitControl(decision.key(), task) : dispatcher.submit(decision.key(), task, 1, true)`),
so the shared model enum never leaks transport framing or queue-admission policy. The decoder drops
unknown kinds, non-positive versions, negative epochs, and blank keys ahead of dispatch so an
unservable key never reaches a background loader. Owner: `DecisionKind`, `DecisionStamp`,
`WorkerDecision`, `WireCodec`, `WorkerListener`, `VersionGuard`.

**The hook tail is isolated in one shared helper.**
`DecisionPlaneSupport.fireHooks` runs listener/hook callbacks inside one exception-isolating loop
shared by the sync and decision planes (loader reads live in `BackgroundReloader`; `EntryView`
snapshots live in `TtlPolicy.snapshot`). The caller checks its hook list for emptiness before
building the capturing callback, so the default no-hook deployment allocates nothing on the apply
path. Owner: `DecisionPlaneSupport.fireHooks`, `SyncContext`, `WorkerListener`.

**The batch frame is decoded before the dispatcher, and every entry becomes a message.**
`INVALIDATE_BATCH` is a frame, not a message: `WireCodec.decodeSync` materialises each accepted
key/version pair directly as the `INVALIDATE` sub-message the listener submits. The record therefore
never holds the batch type, the dispatch layer never sees it, and a refused peer stamp is the only
case that re-stamps a sub-message. The frame is all-or-nothing — an out-of-range count, no usable
entry, or bytes left over after the last entry reject the whole frame — so a truncated batch can
never be applied halfway. Owner: `SyncEvent`, `WireCodec`, `SyncReceiver`.

**Prefix-grouped sync batches, wildcard delimiter partitioning, and surrogate-/blank-safe `LCP` routing.**
Wire `v9` adds `[routePrefix:nullableStr]` to `INVALIDATE_BATCH (5)` and `REFRESH_BATCH (6)`
headers, set automatically to the exact **longest common prefix (LCP)** of the chunk (`null` →
`RouteKind.ALL`). For any key `k` in chunk `B` with `L = LCP(B)` and subscriber prefix `S`,
`k.startsWith(S)` implies either `L.startsWith(S)` or `S.startsWith(L)`, so two-way `sendPrefix(L)`
has zero false negatives. Three concrete failures shaped this design:

1. **Wildcard writer LCP collapse:** A `WILDCARD` gateway/BFF flushing mixed keys
   `[orders:1, users:2, inv:3]` collapsed `LCP` to `""` (`RouteKind.ALL`), defeating prefix filtering
   on all 500 domain pods. `CacheSyncPublisher` therefore partitions batches for both narrow and
   wildcard writers: narrow writers group by `sub.matchedPrefix(key)`; wildcard writers extract
   `delimiterPrefix(key)` up to the first `:` or `/` (capped at `MAX_PARTITION_GROUPS = 16`,
   spilling overflow to the remainder group; zero-alloc fast path when all entries share group 0).
2. **UTF-16 surrogate & blank LCP false negatives:** `ByteWriter` replaces lone surrogates with `'?'`,
   so naive char-level `LCP("😀", "😁")` yielded lone high surrogate `"\uD83D"` → `"?"`, which is
   not a prefix of `"😀"` (silent missed invalidation!). Whitespace `LCP("  a", "  b") = "  "` also
   fails `CacheKeysPolicy.invalidCacheKey`. `WireCodec.computeLcp` strips any trailing high surrogate
   and maps empty or blank LCPs to `null` (`RouteKind.ALL`); `decodeSync` rejects blank non-null
   `routePrefix`.
3. **Budget overshoot, 1-entry batch amplification, and truncated batch fan-out:**
   `CacheSyncPublisher` reserves `ByteWriter.encodedNullableStringSize(chunkLcp)` incrementally in
   `chunkFull` (`headerBytes = 30L + utf8(originInstance)` with no `appName`) so chunks never exceed
   `SyncEntry.MAX_BATCH_BYTES`; 1-entry `INVALIDATE_BATCH` chunks collapse to single `INVALIDATE`
   (`RouteKind.KEY`, matching `REFRESH` and avoiding duplicate key encoding); and
   `WireCodec.peekSyncRoute` validates batch `count` (`1..MAX_BATCH_ENTRIES` and `<= remaining / 9`)
   before fan-out so truncated frames never reach receivers.
   Owner: `CacheSyncPublisher`, `WireCodec`, `ByteWriter`.

**Both batch encodings share one codec path.** `WireCodec.encodeSyncBatch` and `decodeBatch` carry
`SyncType.INVALIDATE` under wire code 5 and `SyncType.REFRESH` under
`SYNC_WIRE_REFRESH_BATCH = 6`; the payload shape is identical (up to
`SyncEntry.MAX_BATCH_ENTRIES = 1000` entries and `MAX_BATCH_BYTES = 128 KiB`, all-or-nothing,
stamped with the highest entry version, routed via `routePrefix` LCP). `sync-refresh-batch.hex` is
the golden vector for the refresh encoding, paired with `sync-invalidate-batch.hex` for
invalidation. Owner: `WireCodec`, `SyncEntry`.

**Same-version priority is INVALIDATE > REFRESH, in arrival order too.** The publisher's
`BroadcastClaim` treats an equal-version INVALIDATE as an upgrade over a REFRESH. The batch fold
must use the same rule: a later equal-version REFRESH must not cover an INVALIDATE of the same
version, or the final state depends on message arrival order. A value-carrying PUT used to outrank a
REFRESH at the same version; with the payload gone there is nothing left for it to carry, so the
claim table holds the two remaining value-plane types. Every covered INVALIDATE is retained in the
covered list, so each reports
`onSkipped(SUPERSEDED)` exactly once; the highest one is also kept as the batch's
fallback removal. When the winning value message falls back to an eviction, the value event
reports `afterRefreshDegraded`. When the policy refuses the winner before it writes, or the
policy call fails, that highest covered INVALIDATE evicts at its own version instead of being
lost with the refused winner. Previously the reduce kept only the highest covered INVALIDATE
and reported it from selected apply branches: lower covered INVALIDATEs never received a
terminal callback, and a policy-refused value message left the covered removal unapplied — the
resident kept serving pre-invalidation data. Owner: `Batch.reduce`, `SyncContext`,
`CacheSyncPublisher.claim`.

**A clear is applied once per watermark.** Every Worker forwards the same clear, so a receiver in a
W-Worker cluster sees W copies. The per-key watermarks already make a duplicate INVALIDATE harmless,
but a clear has no per-key guard: without an applied-clear watermark, one `INVALIDATE_ALL` or
`INVALIDATE_PREFIX` ran W full-table sweeps, killed W times the SingleFlight entries started after
the first copy, and fired `afterClear` W times. `SyncContext` records effective full-clear and
per-prefix watermarks in `EntryLifecycle` (`recordClear` / `recordPrefixClear`) and skips any later
copy already covered by them (`isClearAlreadyCovered`), reporting the duplicate through
`onSkipped(INVALIDATION_TOMBSTONE)` so every message still receives one terminal callback. Owner:
`SyncContext.applyClearBatch`, `SyncContext.recordClear`, `EntryLifecycle.recordClear`,
`EntryLifecycle.recordPrefixClear`.

**A clear sweeps before it reports per-event skips.** The watermarks are already recorded by then, so
`applyClearRun` kills the covered flights and sweeps the table _before_ it walks the accepted events
and fires `onSkipped`. Both steps depend only on `effectiveFull` and the advanced prefixes, and the
skip hook is user code: running it first let a slow hook keep the cleared entries resident and
servable for as long as it ran, and a hook that inspected the cache during the batch observed a state
the receiver had already declared empty. Owner: `SyncContext.applyClearRun`.

**A value event is idempotent at an equal stamp.** A REFRESH whose version the resident
already carries is settled as a skip, before any loader call. The stamp identifies
the write, so a redelivery (a consumer reconnect — the only redelivery a stream has) has nothing newer to contribute:
re-applying it re-fetched the source and restarted the entry's hard and soft TTLs, turning one
at-least-once delivery into extra source load and an unbounded lifetime extension. It also made the
node-id collision warning untrue: two instances sharing a 10-bit node id mint equal stamps, and with
an equal stamp applying, each node overwrote its own value with the other's — the two sides swapped
data instead of both skipping it. INVALIDATE and the clear sweep keep the opposite rule (an equal
stamp applies) because a removal at the same version outranks a value by
`SyncType.priority()`, and a sweep must remove an entry stamped exactly at the clear. A version-less
resident (`dataVersion == 0`) still accepts any stamp on both paths. Owner:
`SyncContext.staleReason`, `writePeerValue`, `VersionGuard.shouldSkipValueWrite`.

### Peer refresh, isolation and error handling

**A peer REFRESH load leaves the ordering threads.** `SyncContext` submits the blocking
reload to a dedicated refresh executor and keeps INVALIDATE and the clear family on the
ordered dispatcher. A REFRESH storm or a slow source previously occupied every scheduler thread
with synchronous `loader.load` calls; the O(1) INVALIDATE and CLEAR tasks queued behind them, so a
cross-node invalidation could miss its whole hard TTL window and a saturated dispatcher forced the
consumer-thread fallback. The refresh slot keeps one active load per key and one newest parked
replacement: equal/lower versions are reported as covered, a parked higher version runs after the
active one, and the version/tombstone guards are re-checked before the write. A superseded task does
**not** evict on the spot: its covered stamp is merged into the slot (`activeCovered` for the active
task — an `AtomicLong` updated via `accumulateAndGet(coveredVersion, Math::max)` so monotonic
raises remain atomic while settling tasks read it lock-free — and `nextCovered` for the parked one)
and handed to whichever task settles last, which reports the
highest stamp it satisfied — the write version, the evicted version, or zero when a replacement is
parked. Evicting at supersede time removed the live resident before its replacement had loaded, so
the replacement saw an absent key: a prewarm-gated pattern refused the cold load
(`NOT_PREWARMABLE`) and the refresh that was meant to renew the key
deleted it instead, while an admitted cold load took the pattern defaults
instead of the resident's declared TTLs. Dropping the eviction without the carry is the
opposite failure: a replacement the policy skips, or one whose load fails, leaves a value the batched
INVALIDATE already condemned, and a soft-expire degradation leaves it serving as stale. The carry
survives two edges that used to lose it. A slot that closes with no replacement left applies the
removal it still owed before it disappears: `pollNextRefresh` discarded `activeCovered` whenever
`next` was null, so when the settling task left a soft-expired resident behind — its own
degradation removed nothing — and a batch had merged an INVALIDATE into the slot while it ran, that
removal vanished and deleted data kept serving out of L1 until its hard TTL. And a value event
refused by the invalidation tombstone applies its covered INVALIDATE before reporting the skip: the
tombstone refuses the _write_, not the removal the same batch carried, so `[INVALIDATE(v10),
REFRESH(v11)]` arriving under a tombstone at `v12` left the `v5` resident in place while the same
INVALIDATE on its own hard-removed it. Both paths now follow one rule: the settle that owns the key
satisfies the covered stamp, and a settle superseded by a parked task hands the obligation over
instead of evicting. Every degradation branch — `settle` returning `INVALIDATE`, a value the loader
declines, an un-prewarmable resident, a throw inside the drain — checks supersession first for that
reason. The load itself always uses `CacheLoader.reload`: a peer REFRESH runs off the caller's stack
whether or not a resident exists, so a loader that overrides `reload` to shed caller-bound state (a
transaction, a security context, an MDC) must not be bypassed for the cold case. When the executor
refuses, both the active task and its parked replacement degrade to a local versioned invalidation
(`SATURATED`), so backpressure costs freshness rather than correctness. A submission failure
that is not a plain rejection, or an `Error` escaping the drain, retires the slot and degrades the
still-running task plus its parked replacement (`FAILED`); leaving the slot behind would make
every later refresh for that key look superseded and be dropped. The drain clears its task cursor
immediately after `executeRefreshTask` returns, before polling for a replacement: the task has
already received its terminal callback (applied, skipped or degraded), and a poll that threw used to
re-enter the cleanup with that settled task still in hand, so the same message was degraded a second
time — `afterRefreshDegraded` fired twice for one delivery and the second eviction could undo a value a
later message had just written. The pool is the
bounded `zetaPeerRefreshExecutor`, sized from the refresh concurrency bound and separate from the
interruptible load pool, so a peer burst cannot park a local read-miss load. Owner:
`SyncContext.scheduleAsyncRefresh`, `drainAsyncRefresh`, `KeyDispatcher`,
`ZetaAutoConfiguration.zetaPeerRefreshExecutor`.

**A cold REFRESH is a prewarm, not a write mirror.** A peer write of a key this node never served
previously loaded it on every instance: an N-way source amplification and an L1 pollution, because
the key was not hot here. `applyValue` now reloads an absent (or logically expired) key only when
the pattern's prewarm trigger accepts the heat signal (`heatView.isHot` when there is no policy
table). A cold key outside the trigger records a versioned invalidation instead — zero I/O, zero
entry, with the tombstone and dedup-flight kill preventing a concurrent old read from refilling it.
A value-carrying PUT no longer exists: the sync plane carries version stamps and invalidation intent
only, so every peer value is loaded through the same cold-refresh gate.
The gate holds again inside the deferred task: a REFRESH admitted while its entry was live can reach
the loader after that entry expired or was evicted, so `executeRefreshTask` re-runs `canColdRefresh`
before the blocking load. Deciding once at enqueue time let a pattern with prewarm off write a cold
value into L1 after the resident expired — the one outcome the gate exists to prevent. The write
itself samples the gate **before** the L1 bin lock: `heatView.matches` ends in
`HeatDirectory.isClusterHot`, which prunes a dead Worker's lease through `clusterLeases` and submits
its passive-end notification, so asking inside `EntryMutations.apply` nested a second Caffeine table's
bin lock and a task submission under this one — the same isolation `evict` already keeps. With
`prewarm == OFF` (or the global warm switch off) the sample is two boolean tests, so the common path
pays nothing. Similarly,
when `applyValue` observes a covered removal or an invalidation tombstone while a strictly newer
in-flight refresh (`coveredVersion + 1 <= activeVersion`) is already running for the key, it folds
that covered stamp into the active slot instead of evicting the resident out from under the newer
refresh; a missing loader declaration emits `SyncListener.DegradeReason.NO_LOADER` rather than conflating
missing wiring with `EMPTY`. Owner: `SyncContext.canColdRefresh`, `applyValue`,
`writePeerValue`, `executeRefreshTask`, `SyncListener.DegradeReason.NO_LOADER`.

**Clear runs resolve subsumption in one pass over actually recorded stamps.** A `Batch.Clear` can
mix `INVALIDATE_ALL` and nested `INVALIDATE_PREFIX` events (`users:vip:` followed by `users:`) while
concurrent local clears also advance watermarks. Computing `appliedClearStamp` in one pass over the
effective full-clear stamp and the prefixes that actually advanced fixes three failure modes of the
former two-pass `covered` + `clearEvents` shape: (1) a narrower prefix clear subsumed by a wider
prefix in a batch that also carried an older full clear no longer reports the older full-clear stamp
instead of the covering wider prefix stamp; (2) a prefix clear superseded by a concurrent local
clear between admission and recording skips with `INVALIDATION_TOMBSTONE` rather than falsely
reporting in `afterClear` at the full-clear stamp; (3) a narrower prefix clear subsumed by a wider
prefix without a full clear is reported at the covering prefix stamp instead of falsely skipped.
Owner: `SyncContext.applyClearRun`, `appliedClearStamp`.

**Control invalidations bypass the global pending budget.** `INVALIDATE`, `INVALIDATE_ALL` and
`INVALIDATE_PREFIX` are O(1) control messages, like a COOL. Under a heavy `REFRESH` burst, weighting
them against the global pending budget caused them to be refused at submission — skipping the
single-key batch fold and the `SyncPolicy`/`SyncListener` path entirely. `SyncReceiver.submit`
routes every non-`REFRESH` event (`!event.isRefresh()`) through `KeyDispatcher.submitControl`,
which keeps their per-key ordering and per-key bound while exempting them from the global budget.
A refused control message still falls back to the no-hook inline invalidation. Owner:
`SyncReceiver.submit`, `KeyDispatcher.submitControl`.

**A degraded REFRESH cannot keep a fresh value; hot keys soft-expire under any heat signal.** The
peer's write already happened, so the local copy is stale by definition. When a REFRESH fails,
returns empty, or has no configured loader, `SyncContext.evict` hard-removes a non-hot resident (or
one with no soft TTL); for a live hot resident with `softTtlMs > 0`, it closes only the soft window
(`softExpiryAt = now - 1`) so the next read triggers a background reload through the application
reader while the entry remains servable until its caller-declared hard TTL. Requiring `isClusterHot`
disabled that fallback in a deployment without the Worker plane or for a purely local hot key, so
`evict` tests `HeatView.isHot`: either a Worker lease or a local TopK hit qualifies. Owner:
`SyncContext.evict`.

**A clear batch has no winner; its shape is the classification.** The clear family shares one
dispatcher channel so all table sweeps serialize, and every clear watermark covers a different key
set. `Batch` is sealed into `Batch.Value` (a non-clear batch reduced to one effective message) and
`Batch.Clear` (every table-wide and prefix clear, applied in one sweep). `SyncReceiver`
routes on the batch type, not on a synthesized winner, so the old `outranksClear` reduction and
the meaningless clear-batch `winner` field are gone. `Batch.Value` still takes a single-message
fast path without allocating a covered list, and `allowSoftExpire()` is derived from the winner
and the covered invalidate rather than stored as a second field that could drift. Owner: `Batch`,
`SyncReceiver.dispatchBatch`, `SyncContext.applyClearBatch`.

**Semantics, stated once.** At-most-once for every sync/decision message (ack before update). A
crash between ack and update loses one message; the next write or the TTL heals it.
Fire-and-forget: no publisher confirms, because all three publish paths are state-oriented and
the next cycle re-sends. Best-effort ordering, with the version guard as the only authority —
the deferred buffer and the direct send paths were never guaranteed to order against each other.

**Origin filtering drops every echo of a sender's own broadcast.** A Worker excludes the sender's
own session when it relays, but a copy can still arrive through another target or from an older
sender, and the sender already applied the mutation locally: a self-REFRESH would
re-process a write this node just published, and a self-clear would repeat a full-table sweep over
a cache it just emptied. The single-key and batched
INVALIDATEs are no different, and were the two that used to be processed: with `Scope.REMOTE` that
deleted the local entry the policy promises to leave untouched, and right after a `dropLocal` it
re-invalidated the key's flight — the one a read had already started on a higher stamp, whose fill
was then discarded. The loopback was kept to heal an invalidate-vs-reload race, which the tombstone
already closes: `dropLocal` records it before the bin-locked removal, and every L1 write path
re-checks `staleAgainstInvalidation` inside the same `asMap().compute`, so an older fill either
loses the lock and is removed or observes the tombstone and is refused. Frames that declare no
origin instance are still processed. Owner: `SyncReceiver.onFrame`.

**Foreign-app and pool isolation lives at `startCall`, not per frame (`v9`).** `TenantGate`
authenticates `x-zeta-app-name-bin` and `x-zeta-group-bin` (plus optional bearer token and mTLS
client identity) once at `startCall` before prefetch or session open, so every `UPLINK` and
`DOWNLINK` stream belongs exclusively to one tenant and Worker pool. Wire `v9` drops per-frame
`appName`, `AppIsolationFilter`, `foreignAppDrops`, and `zeta.isolation.foreign.dropped`. A Worker
relays each `TAG_SYNC` frame only to matching same-tenant sessions inside its own pool, excluding
the origin instance when exact exclusion applies. Owner: `GrpcWorkerServer.TenantGate`,
`SessionRegistry`, `SyncReceiver`, `WorkerListener`.

**The REFRESH receiver does not share the read path's SingleFlight.** Peer `REFRESH` loads run on
`zetaPeerRefreshExecutor` with per-key active/parked slots rather than joining `SingleFlight`. A read
flight already in progress may have started before the peer's write and carries its own pre-read
lower-bound stamp, whereas the `REFRESH` receiver stamps whatever it loads with the **message's**
version: joining an older in-flight read would stamp pre-write data with the post-write version,
pinning stale data in L1 until the next write or hard TTL. `SyncContext` therefore always runs an
isolated `CacheLoader.reload` per refresh slot. Owner: `SyncContext.executeRefreshTask`.

**Collection invalidation is batched.** `Zeta.invalidateAll(Collection, InvalidatePolicy)`
delegates distinct valid keys to `HotKeyCache.invalidate(List, InvalidatePolicy)`, which allocates
one contiguous version block per `MAX_BATCH_ENTRIES` chunk and sends one `INVALIDATE_BATCH`
frame instead of N single-key broadcasts; a `REMOTE` scope uses the same wire shape while leaving
local L1 untouched (and any self-originated loopback echo is dropped by `SyncReceiver.onFrame`).
The decoded batch exposes the highest entry version as the
message version, so the receiver can merge the sender's clock upper bound once. It must not
re-stamp a refused batch with one local stamp: each entry is observed on its own, and only an entry
whose own version breaches the forward-drift bound receives a fresh local stamp — allocated when
the reduced per-key batch is applied, never on the unordered consumer thread. The frame-wide
replacement raised an older, accepted entry past a newer resident and evicted a live value — a
collection invalidation in one key's range could delete data the per-key guard should have kept.
The frame probe only reads the anti-drift verdict and allocates no throwaway stamp; the reduced
entry that is actually applied allocates exactly one. A refused clear batch resolves its
watermarks in ascending peer order before applying the table-wide coverage, so a replacement
stamp cannot invert an older full clear above a newer prefix clear. The `afterClear` events carry
those resolved watermarks, not the refused peer stamps, so a hook and the sweep observe the same
version. A synced write is value-less by construction, so no payload cap or serializer exists on
the sync plane (see [Ruled Out](ruled-out.md) for the retired value-carrying `PUT`).

**A fallback eviction is not a peer INVALIDATE.** When a REFRESH loads nothing or the loader
refuses a peer value, the receiver still evicts the resident under the
message's version and tombstone — but it reports the value event as `afterRefreshDegraded`, not
`afterInvalidate`. That hook means "a peer INVALIDATE was applied"; firing it for a failed value
delivery told observers a peer had explicitly invalidated a key when it had merely failed to
deliver a value, and left the value event with no callback that named its cause. A covered
INVALIDATE folded out of the same batch lost the reduction, so it too is reported as
`onSkipped(SUPERSEDED)`; only the winning event carries the removal effect. The
loader's `isCacheable` is a caller-supplied SPI: an exception is treated as a refusal and takes
the same versioned invalidation path, so it cannot escape the applier and skip the terminal hook
or the covered-INVALIDATE fallback. A loader exception used to be swallowed and reported as `EMPTY`,
so a source outage looked like an absent row and `FAILED` was unreachable on the peer path;
`BackgroundReloader.reloadNow` propagates loader failures (including timeouts) while returning
`null` for an absent value, and `SyncContext.reloadFailureReason` maps each failure vs. empty
outcome to its own `DegradeReason` on `afterRefreshDegraded`. Owner:
`SyncContext.executeRefreshTask`, `SyncContext.reloadFailureReason`, `BackgroundReloader.reloadNow`,
`SyncListener`.

**A failed deduped send drops its claim instead of restoring the displaced version.** The
claim previously rolled back to the version it displaced — but that version's own send may
equally have failed or still be in flight, so the rollback recorded an unsent version as sent
for the whole dedup window and a retry of it was silently skipped. Dropping the claim at worst
re-sends one idempotent broadcast (the plane's at-most-once contract); keeping a phantom claim
can lose the mutation for the window. The release is a `finally`, not a branch after the call:
`sink.send` is a transport SPI and may throw, and an exception on the way out skipped both the
release — leaving the claim to swallow every same-version retry for the window — and the send
failure counter, so an operator saw a transport that never reported a failure. Owner:
`CacheSyncPublisher.publishDeduped`, `publishFrame`.

**A structurally malformed batch is dropped whole, not recovered entry by entry.** The batch frame
is a count and that many key/version pairs: a varint count, then per entry a varint key length, the
UTF-8 key and an eight-byte version. The decoder rejects the whole frame at the first structural
error — a count outside `1..MAX_BATCH_ENTRIES`, a key length that cannot fit, a truncated version, or
bytes left over after the declared entries — as a `null` decode or an exception the transport guard
turns into a dropped frame. Recovering entry by entry is not worth a partially understood tombstone
set: a dropped batch is re-covered by the next write, periodic broadcast or hard TTL. Owner:
`WireCodec.decodeSync`.

### Sync policy API and event model

**The sync vocabulary is split by plane.** `SyncType` published `INVALIDATE_BATCH` — a frame the
decoder unpacks before any policy runs, so no policy could ever observe it — along with
`wireCode()`, `fromWire(byte)`, `priority()`, `isControl()` and `needsJitter()`. A policy that
switched over the enum therefore carried a dead branch, and four of its predicates described the
transport, not the operation. `SyncType` now holds the four business operations with `isClear`/`isRefresh`; the byte, the batch
carrier and the dispatcher/reducer rules moved into `WireCodec` (six internal wire constants,
`SYNC_WIRE_INVALIDATE`..`SYNC_WIRE_REFRESH_BATCH`, codes `1..6`), and `SyncType.priority()` is the
one equal-version tie-break shared by the batch reducer and the publisher, so no enum leaks a wire
or dispatcher API. `SyncEvent.withVersion`
became package-private for the same reason: re-stamping is the plane's clock-drift repair, and a
policy that re-stamped would have its answer applied at a version no peer ever published. Owner:
`SyncType`, `SyncEvent`, `WireCodec`, `SyncReceiver`, `Batch`,
`CacheSyncPublisher`.

**Skips and degradations are different enums.** One fourteen-value skip reason served both
`onSkipped` (five "nothing happened" reasons) and `afterRefreshDegraded` ("something else happened"
reasons), so every `switch` on either side carried a dead half. `SyncListener.SkipReason` keeps the five,
`SyncListener.DegradeReason` takes the nine value-side reasons (including `NO_LOADER`, separating missing
loader wiring from `EMPTY` where a loader ran and returned `null`), and `afterRefresh` /
`afterRefreshDegraded` replace `afterValueApplied` / `afterValueDegraded`;
`afterRefreshDegraded` also reports `SyncListener.DegradeEffect` (`REMOVED` / `SOFT_EXPIRED`): the same reason
reaches both effects depending on whether the event's batch carried its own removal, and the
difference is the whole question a hook auditing "did this cost us a query" asks. Owner:
`SyncListener`, `SyncListener.SkipReason`, `SyncListener.DegradeReason`, `SyncListener.DegradeEffect`, `SyncContext`.

**`SyncPolicy.Context` mirrors `HeatContext` and answers the clear question directly.** `current()`
became `entry()`, and `hasLiveEntry()`, `isLocalHot()`, `isClusterHot()`, `isHot()`,
`isKeepWarmArmed()` and `policy()` join it, so the two decision contexts answer the same read-only
questions with the same words (on `HeatContext`, the trivial `hadActiveLease()` alias for
`endedLease() != null` was dropped). The shipped
shape exposed `namespace()` and a `decodeKey`, and the decoder had a real bug: it only tested
`event.key() == null`, so a PLAIN `INVALIDATE_PREFIX` with `key = "users:"` decoded to the empty
string — a prefix is well-formed as a key for a decoder that never knew the difference — and a policy
branching on "is this a single key" saw a key where the contract promised `null`. With flat keys
there is nothing to decode: `event()` carries the key or prefix the peer sent, `policy()` answers the
rule that governs it, and `entry()` is the resident or `null`. A table-wide clear is the one event
whose `key` is `null`, and the Javadoc now says exactly that instead of promising `null` for every
clear. Owner: `SyncPolicy`, `SyncPolicy.Context`, `SyncContext.PolicyContext`.

**`SyncPolicy.ValueAction.Invalidate` / `Skip` are classes with private constructors.** Both are
stateless, so `SyncPolicy.ValueAction.INVALIDATE` / `SKIP` are the only instances any caller needs — and as public
records they also accepted `new Skip()`, a second object with the same meaning and a different
identity, invisible to any `==` a policy or a test might make. They stay in the sealed `permits` list
so pattern matching and exhaustive switches are unchanged. Owner: `SyncPolicy.ValueAction`.

**The sync plane has one event type.** A wire frame decodes straight into the `SyncEvent` that
`SyncPolicy`, `SyncListener` and `SyncContext` consume; the wire sync frame is
gone. _The failure it removes:_ the two records were isomorphic except for how a table-wide clear
named its target — `"*"` in the transport shape, `null` in the event — so every path between the
decoder and the context had to translate, and a clear that missed a translation point carried a
literal `"*"` key into the L1 sweep. Applying a batch also re-allocated an event per covered message
(`SyncEvent.from(...)`) on the steady-state path. _What holds it now:_ the decoder is the single
translation boundary — it emits `key = null` for `INVALIDATE_ALL` — and `SyncEvent.withVersion`
returns `this` when no re-stamp happened, so the common path allocates nothing beyond what the
decoder already built. The batch-entry pair keeps its own small record (`SyncEntry`) because a
framed batch is the one shape that is not an event. Owner: `WireCodec.decodeSync`, `SyncEvent`,
`Batch`.

**A drift-inverted batch still lands its removal.** A batch carries a value and, separately, the
highest removal it covered. Those stamps are resolved independently, and a clock-ahead peer can be
re-stamped lower on one of them: the covered INVALIDATE may end up **above** the value it arrived
with. The value is then refused and the covered removal applied at its own stamp — in the
pre-check branch, in `settleStaleValue`, and on all three synchronous degradation paths
(`SyncPolicy.Admission.INVALIDATE`, a cold refusal, no loader). The comparison runs before the
loader, not only on the stale branch: a drift-inverted value that reached the loader wrote L1 and
fired `afterRefresh` exactly before the covered fallback deleted the entry it had just announced.
The failure this closes: `applyValue` compared only the value's stamp against the resident, found
nothing stale, degraded the value to an eviction at the _value's_ version — below the resident — and
returned, so the newer removal was never applied and the key served pre-invalidation data until its
hard TTL. `degradeSlot` applies whatever covered stamp the released slot still owed before the slot
disappears, and `resolveClearStamps` maps each clear stamp to its effective value **before** taking
the maximum: taking the raw maximum first published a stamp the local clock never accepted. Owner:
`SyncContext.applyValue`, `settleStaleValue`, `rejectOrFoldValue`, `degradeToInvalidate`,
`degradeSlot`, `resolveClearStamps`.

**A clear is deduplicated against the one ledger every removal path writes.** `isClearAlreadyCovered`
reads the full-clear stamp from `EntryLifecycle` and, for duplicates inside one batch, against the
marks the batch has already accepted. A separate counter in the sync receiver could not see a local
`clear()` that never passed through it. The failure this closes: a delayed peer `INVALIDATE_ALL` at
or below a locally applied clear was admitted, swept the table again and called
`SingleFlight.invalidateAll()` — killing loads that had started _after_ the local clear, i.e. loads
that were reading post-clear data. Inside one batch the same hole admitted the duplicate twice
(two Workers forwarding one clear): the policy saw two events, the hooks reported two clears, and
the repeat received no terminal skip callback. Owner: `SyncContext.isClearAlreadyCovered`,
`applyClearBatch`, `EntryLifecycle.clearStamp`.

**Heat is sampled outside the bin lock.** `SyncContext.evict` asks `HeatView.isHot` before entering
`cache.asMap().compute`, so the eviction path holds no bin lock while a cluster-heat probe prunes a
dead Worker's lease (a second Caffeine table's bin lock) and submits its passive-end notification.
The failure this closes: the mapping function nested one cache table's lock inside another's, on
every synced eviction, and lengthened the L1 bin hold with work the answer did not need — heat is an
asynchronous suggestion, never part of the eviction invariant. `softExpireHot` stays `false` for a
plain `INVALIDATE`, so the probe is not even consulted there. Owner: `SyncContext.evict`.

**A closed sync listener drops frames before decoding.** `SyncReceiver.destroy()` sets `closed`
before closing the dispatcher and `onFrame` returns on it, matching `WorkerListener`. The failure
this closes: frames in flight during shutdown still decoded, mutated the stamp clock, triggered a
node-id collision heal, incremented `syncDispatchRejections` on a dispatcher that can only refuse,
and ran `fallbackEvict` — a refused clear could even start an O(N) sweep on the shutdown thread.
Owner: `SyncReceiver.destroy`, `SyncReceiver.onFrame`.

## Dedup lifecycle

**SingleFlight is dedup, not a cache.** The leader retires its flight as soon as the load
settles — before it completes the shared future — so a later miss re-runs the reader instead of
replaying a completed future, and a waiter woken by the completion that retries cannot re-elect
the settled flight. The table deduplicates concurrent loads only; there is no completed-result
window to serve stale data.

**Every L1 mutation or removal kills an in-flight load.** A load admitted before a write or
removal must not commit its pre-mutation value, so every path that removes or overwrites L1
calls `SingleFlight.invalidate(key)`: invalidate (single/batch), the sync receiver's applied
removals, `putLocal`, `putThrough`, and the clear paths (`invalidateAll` / `invalidatePrefix`).
**If you add a mutation site, wire it here too.** The write-through tail drops the entry only when
its store applied: a refused write was superseded or tombstoned, so the newer mutation already
retired the flight it outranked, and invalidating unconditionally would kill a flight created
afterwards for the newer value. Hard expiry is not a mutation: a load already in flight is
fresh data, and the version guards reject anything older, so the read path's logical-expiry
branches do not invalidate. Invalidating there would let every concurrent reader that saw the
same expired entry kill the load the previous reader had just started — the cache-stampede
failure the dedup layer exists to prevent.

**The leader owns the whole flight.** It admits under the breaker, runs the reader, commits,
retires its flight and completes the future — retiring first is what closes the retry window a
woken waiter would otherwise see. Breaker settlement stays on the thread that ran the reader
(inline, before the completion; on the executor, inside the task), except a timeout, which settles
from the timing thread so a wedged reader cannot keep the flight out of the breaker; and
`putThrough`, `putLocal`
and `refresh` invalidate the key's dedup entry _after_ their L1 apply through the shared
`finishApplied` tail (`applyWrite` / `applyRefreshWrite`) — before its optional broadcast, so a
failed send cannot leave the pre-write future replayable (commit first, then drop). The read path
needs no post-commit
removal step because the commit happens inside the load.

**A timeout is a settlement, not a detached future.** The interrupting timeout and the reader's
normal return compete for one settled-bit CAS on the flight. The timeout path settles the breaker as a
failure before it completes the shared future, so a reader that ignores its interrupt and blocks in
uninterruptible I/O still counts against the breaker and a waiter woken by the timeout sees the
updated state. A worker that returns after the timeout loses the CAS: its late value never reaches
L1 and never becomes a breaker success. The success path settles the breaker before completing the
future for the same reason — a woken waiter must never observe the flight before the breaker
outcome it belongs to. Reader failures are tagged with a private `ReaderFailure`, a plain
`RuntimeException` rather than a `CompletionException`: `CompletableFuture.get()` unwraps a
`CompletionException` before wrapping it in `ExecutionException`, which would strip the tag a
joining follower needs, and a reader-thrown `TimeoutException` would then be misread as the dedup
layer's own budget timeout. Only the dedup layer's own timeout and submission rejection stay bare,
so a reader-thrown `RejectedExecutionException` or `TimeoutException` is a `FAILED` load, not a
suppression. The join-side classifier unwraps exactly the join envelope, never the reader's own
cause chain. Owner: `SingleFlight`.

**A follower joins interruptibly; the reader's thread owns the interrupt flag.** The flight is a
`CompletableFuture`, and `join()` ignores interrupts — a follower of an inline leader (no timeout
budget) could not respond to shutdown or request cancellation. The join therefore uses `get()`:
an interrupt cancels the wait with `FAILED(InterruptedException)` and restores _that follower's_
flag, while the reader's own thread restores its flag only where it observed the interrupt (the
inline leader and the isolated loader). A waiter must never inherit an executor thread's interrupt
for a failure it merely observed. Owner: `SingleFlight.settle`, `runInline`, `loadIsolated`,
`HotKeyCache.resolveFailed`.

**A killed load and a completed load leave the table differently.** `SingleFlight` entries are
flights that are themselves the shared `CompletableFuture`, carrying a write-path kill bit in the
same word as the settlement bit and the breaker stamp: `invalidate`/`invalidateAll` set the kill bit
(and leave the waiters their future to complete), while the leader's own removal is bookkeeping
that never looks like a kill. The leader reads the kill bit before committing, so a load superseded by
a local write, a peer apply or a clear serves its waiters but never re-populates L1. Breaker
settlement is leader-only and happens on the thread that performed the downstream call, so a
mid-batch election failure cannot strand a HALF_OPEN probe and the batch path needs no cleanup
pass.

**One flight object carries the whole election.** `InFlight` extends `CompletableFuture`, and one
volatile `long` packs the 61-bit breaker stamp, the settled bit, the backlog bit and the kill bit.
The field is mutable and `volatile` because every transition goes through a `VarHandle`:
`findVarHandle` on a `final` field yields a handle whose write modes — `compareAndSet`,
`getAndBitwiseOr`, `getAndBitwiseAnd` — throw `UnsupportedOperationException` on the first load, and
the plain reads behind `isInvalidated()`/`stamp()` need the same visibility as the writes. The
backlog and settlement bits are set and cleared with one `getAndBitwiseAnd`/`getAndBitwiseOr` each,
which returns the prior word: a compare-and-set loop bought nothing for a single-word update and
turned a contended settle into a retry storm.
The flight is created inside `computeIfAbsent` after breaker admission, so a rejected load allocates
only the small holder that publishes the candidate back to this call, never a discarded future. A
caller that finds an existing flight allocates no flight, only the small election result. Leadership
is decided by identity with the candidate this call's mapping function created: the call that
inserted the flight is the leader, and every other call — including a same-thread re-entry that
reuses the flight — is a follower. A claim bit set after insertion cannot make that distinction: a
follower descheduled between insertion and claim could steal the role, which would run a
`callerRunsLoader` reader on the wrong thread and lose the caller's transaction and MDC, and the
creator's own re-entry would see the bit and run the reader a second time. The flight records the id
of the thread running its reader; a follower that finds that id equal to its own throws
`IllegalStateException` instead of joining a future only it can complete, converting the old
self-join (a permanent block under caller-runs, a budget-long stall on the executor) into a fast
failure. A follower whose leader was refused by the executor resolves to the same
`SUPPRESSED_EXECUTOR` outcome as the leader, not to a raw rejection.

**A batch elects each distinct key exactly once.** `SingleFlight.load(Iterable, ...)` skips a key
already present in its `elections` map before calling `elect`, so a duplicated key reuses its first
flight and outcome, the reader runs once, and one logical read is counted once. Electing per
occurrence would consume a second stamped `HALF_OPEN` probe in the window where the first election's
flight had already failed out of the dedup table: the second `elect` pays `tryAcquireStamp` before
the batch map can discard it, and no leader ever settles that stamp. The probe slot stays reserved
for the rest of the episode, shrinking the recovery quota; enough duplicate batches can pin recovery
at the one-probe floor and make a recovered source look permanently degraded. `computeIfAbsent` also
performs breaker admission inside the atomic insertion, so a caller that loses the election never
consumes a probe at all. Owner: `SingleFlight.load`, `SingleFlight.elect`.

**A settled flight is never finalized twice.** `finishFlight` returns immediately for a flight that
is already complete. The only way to reach it twice is a cancellation callback: `close()` and the
detach hook settle the flight first and cancel its task second, so the cancellation re-enters the
completion handler on the settling thread. That thread can be inside Caffeine's eviction
notification — a size or expiry eviction calls the listener from within the removal it is performing
for that key — so the re-entry would remove the very mapping being evicted, and a leader timeout
that arrives after the shutdown already answered the waiters with a suppression would still
increment the leader-timeout counter, the signal operators read as source degradation. A
single-caller tail keeps the flight's state, its backlog slot, its breaker outcome and its metrics
owned by whoever finalized it. Owner: `SingleFlight.finishFlight`, `submit`, `detach`.

**Submission cancels last.** The leader's `submit` re-checks the closed flag after handing the task
to the executor, and it retires the flight before cancelling the task — the same order `close()` and
the detach hook use. Cancelling first let the synchronous cancellation callback win the settlement
CAS, so a coordinated shutdown was classified as `FAILED(CancellationException)` for the caller and
recorded as a breaker failure instead of a released probe. Owner: `SingleFlight.submit`.

**A full clear invalidates flight by flight.** `invalidateAll` removes each key's flight through
`invalidate(String)` instead of one table-wide clear. Caffeine reports the explicit removal of a live
flight through the removal listener, never the eviction listener, so a table-wide clear dropped the
flight it removed from the table (and every joiner's future) without invalidating it or detaching
it, and the flight reached neither `detachedActive` nor `close()`'s snapshot. A load elected
concurrently with the clear — after the per-key traversal passed its key — was then owned by nobody:
`shutdownNow` discarded its queued task without completing the future and every thread joining it
blocked forever, with a HALF_OPEN probe still reserved. Per-key removal also leaves a load elected
after the traversal running, which matches `invalidatePrefix`: its stamp outranks the clear's, so its
fill is legitimate. Owner: `SingleFlight.invalidateAll`, `invalidate`.

**Shutdown fails every live flight.** Spring destroys `SingleFlight` before
`zetaLoadExecutor`, but the executor's `shutdownNow` drains queued tasks without completing
their `CompletableFuture`. Without a close hook a caller already joining one of those flights blocked
forever, `pendingLoads` never returned, and a HALF_OPEN probe slot stayed reserved. `close()` sets a
closed flag, removes every live flight, releases its backlog slot once when the load has already
claimed one, settles the breaker as abandoned and completes the future with
`RejectedExecutionException`, which the join classifier maps to `SUPPRESSED_EXECUTOR`. A load that
elects after the flag is set takes the same suppression, on both the single-key and batch paths. A
flight that leaves the table between the sweep's two snapshots — explicit invalidation or an eviction
notification racing `close()` — is retired by the detach hook's own `closed` check: without it the
flight sat in neither collection, and the executor's `shutdownNow` discarded its queued task without
completing the future, so every thread already joining it blocked forever. A task the executor starts
after its flight was settled exits before calling the reader: the flight is done, so the value could
never be committed, and running the reader only spent a downstream query during shutdown. The
election's own shutdown withdrawal also completes the inserted candidate exceptionally, not only
removes it and releases the probe: a follower could observe that candidate between the insertion
and the removal and join a future no leader would ever finish. The previous shape had no close
path. Owner: `SingleFlight`.

**One dedup table carries one payload shape.** The single-key and batch read paths both submit
`VersionedValue` carriers. They share one dedup table, so a single-key read and a batch read
racing the same missing key elect one leader and the other joins its future — with heterogeneous
payloads the joiner either threw `ClassCastException` or nested the carrier inside a fresh
carrier and cached that; sharing the carrier also gives the follower the leader's own pre-read
stamp (the stamp is the value's lower bound, not the joiner's later allocation). Owner:
`HotKeyCache.loadAndCache` (batch).

**A batch read elects per key and settles per shard.** `getAll` turns N point reads
into one source call per circuit-breaker shard, but the flight cannot be "one future for the batch":
a `get(k)` that arrives while the batch is in flight has to join it, and a second batch covering the
same keys has to join it too — otherwise two concurrent page reads send the same query twice, which
is the failure the verb exists to prevent. So every elected key gets its own `InFlight` in the
shared table plus one `batch` back-pointer, and the `BatchExecution` owns the shard's single breaker
admission (one probe, one verdict, one downstream call) and one settlement bit. The single-key hot
path pays one null field, and per-key completion falls out of the table it already had. Five edge
guards close batch-only failures: (1) `runInlineBatch` checks `closed || settled` before calling the
source, preventing a `callerRuns` batch racing `close()` from hitting downstream after shutdown;
(2) `failBatchForClose` retires entries from `inFlightLoads` via `retireAndFailEntries` so flights
elected concurrently with `close()` do not linger in the table; (3) `settleIsolatedShard` snapshots
the returned map before calling `breaker.onSuccess`, so a map that throws on `get(key)` records a
failure instead of a success; (4) `electShard` rejects same-thread re-entry before admitting a shard
so re-entrant calls fail fast without spending a downstream query; (5)
`loadCacheEntry` marks in-flight background renewals superseded when a foreground load stores a
value so a slow `renewHard` cannot resurrect a pre-load value under an older TTL. Owner:
`SingleFlight.loadBatch`, `BatchExecution`, `InFlight.batch`, `HotKeyCache.loadCacheEntry`.

**One pre-read stamp per shard, never a block and never a commit-time stamp.** A contiguous block
reserved before election gives every key a version older than an invalidation that lands while it
waits, so the whole fill is refused; a stamp taken at commit time outranks the invalidation that
landed during the I/O, so `staleAgainstInvalidation` and `VersionGuard.shouldSkipValueWrite` both
pass and the old value returns for a full TTL. One stamp taken after election and immediately
before the source call is the only shape that is both efficient and safe: the tombstones, the
prefix watermarks and the entry version all compare per key, and a read fill carries no wire block
that needs contiguous versions. Owner: `HotKeyCache.stampedBatch`.

**Liveness is unconditional; the probe is gated.** Every flight's table removal and exceptional
completion is covered by at least one unconditional path — close's per-flight trigger,
`abandonBatch`'s sweep, or the winner's sweep — while only the `trySettle` winner records the
breaker verdict and releases the probe. Gating the removal on the settlement bit strands exactly
the keys an electing thread inserted after close's snapshot: close never saw them, and the elector
returned believing close owned the batch, so every follower of those keys waited for its timeout.
Owner: `SingleFlight.abandonBatch`, `failBatchForClose`.

**A batch never settles on its reader thread.** `InterruptingAsync` publishes a timeout on the
settlement executor and a normal completion on the worker thread, so both have to converge on one
`finishBatch`; a task that settled inline would either double-settle — the timeout losing the bit
after the commit it was supposed to prevent — or, on an `Error` thrown out of the reader, leave
the shard's flights and its probe behind with nobody left to release them. Owner:
`SingleFlight.finishBatch`.

**A caller-affine multi-shard batch elects and runs one shard at a time.** Electing every shard
before running any installs the second shard's flights with `runningThreadId == 0`; a reader of
the first shard that reads a key of the second joins a flight only this thread can run, and the
re-entrancy guard cannot see it because that batch has not started. Deadlock, not a slow read.
Owner: `SingleFlight.loadBatch` (dispatch order).

**A fatal `Error` drains its shard, then leaves.** Continuing after an `OutOfMemoryError` spends
source calls whose answers the caller can never receive — `resolveFailed` rethrows an `Error` and
the aggregation discards the partial map — while marking the remaining shards `REJECTED` forges
`SUPPRESSED_EXECUTOR`, presenting a JVM `Error` as executor saturation. The caller-affine path
therefore stops committing, retires and fails every remaining flight of the current shard, and
rethrows; a non-caller-affine call has already dispatched every shard, so it reports the `Error`
through the per-key outcome instead. Owner: `SingleFlight.runInlineBatch`, `finishBatch`.

**A shutdown close allocates one rejection per sweep and fails each batch once.** `SingleFlight.close`
builds one `RejectedExecutionException` for the whole stranded set and skips batch flights that are
already complete, while `elect`'s failure path abandons through `tryAbandonBreaker` instead of
calling `breaker.onAbandoned` directly. The failure this closes: a batch with K keys constructed K
stack-traced exceptions and repeated the batch sweep per key, and an election that threw after a
concurrent path had already settled the candidate released a `HALF_OPEN` probe slot a second time.
Owner: `SingleFlight.close`, `SingleFlight.elect`.

## Buffering and ordering

**The pending map is bounded, and the bound is a drop.** `MAX_PENDING_ENTRIES` was only a flush
trigger: crossing it expedited the armed flush but the map kept growing, and a flush that never ran
(scheduler starved, or a rejected scheduling call swallowed by the caller) left it unbounded — one
entry per distinct key touched, for as long as the stall lasted. It is now a hard cap: past it a
record for a key that is not yet buffered is dropped and counted in `saturationDrops()`, and the
flush it forces is immediate. The trigger is `>=` the cap, not `>`: the record that fills the buffer
is exactly the one whose _successor_ would be refused, so waiting for a drop to arrive before
expediting meant the buffer's own capacity was spent before the flush it exists to force. A record
for an already buffered key still merges, since it costs no entry. REFRESH is a hint that the next
write or the hard TTL re-converges, so shedding the newest hint is the cheap side of the trade;
INVALIDATE is not, and does not drop (see above). Owner: `BroadcastBuffer.mergeInto`, `record`.

**A synchronous drain walks the swapped map; it does not copy it.** `drain` swaps the pending map
under the write lock and, with no send executor, must publish it inline. It copied the already
quiescent map into a `List<SendItem>` first — the map is unreachable to records at that point, so the
copy bought nothing — and a `SendItem` duplicated the shape of the `SyncEntry` the chunked async
path already sends. The copy doubled the peak heap of the one drain that runs when the buffer is at
its largest (shutdown, or a saturated executor), and the private record added a per-entry allocation
on top. Owner: `BroadcastBuffer.drain`, `sendMap`, `send`.

**The sync buffer owns the invalidation send and its causal cancellation.** All peer broadcasts leave
through `BroadcastBuffer`: `REFRESH` through the deferred map, the `INVALIDATE` family through the
immediate send. An `INVALIDATE` at version `v` cancels every buffered `REFRESH` for the key at or
below `v` before the message leaves. The cancellation used to live in four `CentralDispatcher`
methods, i.e. it was a caller obligation: a new invalidation shape that forgot the eviction shipped
a buffered refresh after the invalidation that superseded it and re-warmed deleted data on the peers
(or, with the invalidation dropped, pinned it until the peer's hard TTL). Folding the send into the
buffer makes the rule impossible to skip, and the publisher and send executor also have one owner.
Owner: `BroadcastBuffer`.

**Deferred sends merge by version.** `BroadcastBuffer` defers `REFRESH` for a short window and
flushes on a dedicated single-threaded bounded executor. Deferral batches a burst of refreshes into
fewer sends and moves the send off the caller. The pending map merges by version: within one
space the strictly newer allocation wins, so an out-of-order record can never regress the
pending version and silently drop the newer refresh's broadcast. It also holds the swap read side
across the merge, so a record racing a flush swap is never stranded outside both maps.
Cancellation follows the same stamp: a pending record is removed only while its live version is
at or below the invalidation's, and the removal re-reads the live entry atomically, so a record
merged after the sweep observed it is still judged by its version rather than its object
identity.

The schedule fast path also leaves an armed task in place when it is already due
(`getDelay <= 0`), not only when the record arrives inside the deferral window. A burst of
concurrent records must not queue on `scheduleLock` only to discover the flush is already pending;
that is exactly the write rate at which the buffer is busiest. Owner:
`BroadcastBuffer.ensureFlushScheduled`.

**The deferral window never slides, so it needs no cap.** The record that arms the flush fixes its
fire time; later records inside the window merge into the pending map and leave the armed task
alone. A `max-defer-ms` ceiling on top of that was unreachable in the shipped configuration
(`flush-delay-ms <= max-defer-ms`, so the armed flush fires no later than the cap) and wrong in the
reverse one, where a single record still waited the whole `flush-delay-ms`. It was not free
either: every `record` paid a `TimeSource.monotonicMillis()` call and a volatile read to maintain
an anchor that only the unreachable branch consumed. The property is gone, and the pending-count
cap (`MAX_PENDING_ENTRIES`) remains the only reason to expedite an armed flush.

**Crossing the cap re-arms the one pending flush; it never queues a task per record.**
`BroadcastBuffer.record` calls `ensureFlushScheduled(true)` after the merge and reuses the armed
future when one exists, so a burst across `MAX_PENDING_ENTRIES` costs at most one extra schedule.
Calling `scheduler.execute(flushAndReset)` for every over-cap record enqueued an unbounded number of
tasks into the shared scheduler's queue; the reporter flush tick and the sketch decay share that pool
and must run before the queue can drain, so a write burst delayed detection and reporting exactly
when the buffer was busiest. Owner: `BroadcastBuffer.record`, `BroadcastBuffer.ensureFlushScheduled`.

The approximate size counter is decremented in the same bin compute that removes an evicted entry,
and evictions and records both hold the swap read side while a flush reset holds the write side. An
empty map therefore cannot look over its cap, and a record that loses its entry to a flush swap
finds size zero instead of arming a deferral window for nothing. A `REFRESH` record also carries a
currentness predicate evaluated under that read side twice — before the merge and again after it.
The two stores form a Dekker pair with the invalidation path, which records its tombstone before
evicting pending entries: either the invalidation sees the record and removes it, or the record sees
the tombstone and removes itself. A single pre-merge check left the window open, because both sides
hold the shared read side and neither waits for the other.

**A REMOTE invalidation cannot cancel a `REFRESH` that has not entered the buffer yet.** `REMOTE`
deliberately records no local tombstone and leaves the local entry untouched, so the currentness
predicate cannot see it; a `REFRESH` started before the invalidation can still be merged after the
cancel sweep. A peer that received the `INVALIDATE` rejects the older `REFRESH` through its own
per-key tombstone; a peer that missed it converges through the at-most-once contract and its hard
TTL. Closing the window would require a second bounded per-key cancel watermark inside the buffer,
or a local L1 tombstone that changes `REMOTE`'s local-fill semantics; the residual is bounded by the
peer version guard, so both were ruled out. Owner: `BroadcastBuffer.record`,
`HotKeyCache.invalidate`.

**Shutdown drains the last deferral window synchronously.** `BroadcastBuffer` is destroyed before
`zetaSendExecutor`, whose own destroy drains for a bounded window; an asynchronous handoff on the
way out could still race that budget. `destroy()` swaps the pending map and sends inline, so the
last window (up to `flush-delay-ms`) is not lost on restart. A transport failure during that drain still
drops the batch — the buffer is lossy and the sync plane is at-most-once. Owner:
`BroadcastBuffer.destroy`.

**A flushed snapshot is chunked into detached carrier lists and sent as REFRESH batches.** The send
executor receives at most `SEND_CHUNK_SIZE` (1,024) entries per submission, and each chunk is its
own `ArrayList` of `SyncEntry(key, version)` records — never a `subList` view and never the swapped
map's `Map.Entry` objects. A view keeps the parent array, and a `ConcurrentHashMap` entry keeps a
field reference to its whole map, so either would let one surviving chunk pin every entry and
payload of the snapshot until the last chunk ran; the detached carrier releases the map and each
sent chunk as soon as its send returns. Each chunk then goes through
`CacheSyncPublisher.broadcastRefreshBatch`, which splits at `SyncEntry.MAX_BATCH_ENTRIES` and
`MAX_BATCH_BYTES`: one entry is sent as a single-key `REFRESH`, multiple entries as one
`REFRESH_BATCH`. This removes the previous amplification where a 50 ms coalescing window of N
distinct keys was split back into N single-key `REFRESH` frames. The synchronous path sends the
quiescent map through the same `broadcastRefreshBatch` interface. Chunks are submitted in iteration
order, but per-key convergence is version-guarded and order-independent. Owner:
`BroadcastBuffer.submitSendChunks`, `BroadcastBuffer.sendMap`, `CacheSyncPublisher.broadcastRefreshBatch`,
`SyncEntry`.

**Refresh batch dedup claims roll back only on the failed chunk.** `broadcastRefreshBatch` claims
each entry through the shared per-key `BroadcastClaim` window before encoding. If a chunk's
publish returns false or throws, only the claims installed by that call for the failed entries are
released, so a retry is not suppressed by a phantom claim from an undelivered batch while claims
from earlier successful chunks remain in force. Owner: `CacheSyncPublisher.broadcastRefreshBatch`.

**Single-key INVALIDATE micro-batches opportunistically, and never drops.** `BroadcastBuffer.invalidate(key,
version)` first performs the causal cancel of buffered REFRESH entries at or below `version`. With no
`sendExecutor` it publishes the single-key frame inline as before. With a `sendExecutor` it merges
the `(key, version)` pair into a bounded `pendingInvalidates` map (same-key keeps the maximum
version) and reuses a cached `invalidateDrainTask` to drain immediately, so a low-QPS invalidation
still leaves as one `INVALIDATE` frame with no extra latency while a concurrent burst coalesces
into a single `INVALIDATE_BATCH` (chunked at `SyncEntry.MAX_BATCH_ENTRIES`). If the pending map is
at its cap, the buffer is closing, or the executor rejects the drain task, the invalidation is
published on the caller's thread instead of being dropped; `destroy()` drains pending invalidates
synchronously before Spring stops the executor. Owner: `BroadcastBuffer.invalidate`,
`BroadcastBuffer.invalidateDrainTask`, `BroadcastBuffer.destroy`.

**Measured layout (`SyncEntry`).** Windows 11 (`10.0.29728`, `AMD64`), JDK `21.0.11+9-LTS-211` (HotSpot 64-bit, mixed mode, sharing; default VM flags aside from explicit oops mode), JOL 0.17 `ObjectLayoutAudit` over `benchmark/target/benchmarks.jar`:

| Mode                               | Instance Size (B) | Header (B) | Internal Gaps (B) | External Gap (B) | Key Offsets / Padding      |
| ---------------------------------- | ----------------: | ---------: | ----------------: | ---------------: | -------------------------- |
| `-XX:+UseCompressedOops` (ref 4 B) |                24 |         12 |                 0 |                0 | `key@12(4), version@16(8)` |
| `-XX:-UseCompressedOops` (ref 8 B) |                32 |         12 |      4 (`12..16`) |                0 | `version@16(8), key@24(8)` |

Compressed oops packs `key` into the 4 B header hole for a zero-waste 24 B record; uncompressed oops leaves a 4 B internal gap at `12..16` and places `key` at `24` for a 32 B instance.

**A send failure is counted where the batch is sent.** `CacheSyncPublisher.publishSync`
returns `false` on a transport error instead of logging one WARN per message, and
`BroadcastBuffer.send` sums the failures and emits one WARN per executor chunk. Before this rule
the publisher swallowed each exception and logged it with a full stack trace, while the public
broadcast methods returned `void`; a 1,024-key chunk produced 1,024 WARNs, and
`BroadcastBuffer.sendFailureCounter` stayed at zero because the catch around the void calls could
never fire. The `zeta.sync.refresh.dropped` meter therefore missed a real transport
outage while the log flooded. Invalidation publishes are one message each and log one WARN on
failure; their volume counter stays in the publisher. Owner: `CacheSyncPublisher.publishSync`,
`publishDeduped`, `BroadcastBuffer.send`.

**A refused send chunk strands only itself.** `BroadcastBuffer.submitSendChunks` splits the swapped
snapshot into independent `ArrayList` chunks of at most `SEND_CHUNK_SIZE` entries and submits each
chunk separately (returning immediately when `remaining == 0` instead of replacing `chunk` with an
immutable `List.of()`); `swapBuffer` shares the lock-and-swap sequence between the `REFRESH` and
`INVALIDATE` maps. When the send executor rejects a submission, `submitSendChunk` drops that chunk,
adds its size to `saturationDrops`, and every other chunk still ships. Submitting the whole snapshot
as one task made a single rejection — a saturated pool, a shutdown race, or a custom executor
throwing on submission — strand every pending INVALIDATE/REFRESH of the flush, up to
`MAX_PENDING_ENTRIES` records, so peers converged only through their hard TTL even though the
buffer had successfully flushed. Per-key convergence stays version-guarded and order-independent,
so chunk order adds no ordering requirement. Owner: `BroadcastBuffer.submitSendChunks`,
`BroadcastBuffer.submitSendChunk`.

**The batch is the unit of work, and it is reduced before anything is applied.** The receive side
does not preserve an origin's send order: the ordered dispatcher runs on parallel scheduler lanes
(default 6) that deliver concurrently, and the publisher submits each message type independently, so even one origin's `[REFRESH v10, INVALIDATE v5]` can
reach the dispatcher with the INVALIDATE first. `KeyDispatcher` therefore hands a key's whole
granted batch to `Batch.reduce`, and the handler keeps only its highest-version message: the
final state of a key is decided by that one message, so every message it covers would be applied
and immediately overwritten. Reducing first means a superseded REFRESH never runs the loader, and a
superseded INVALIDATE never takes a cache-bin lock. Every covered REFRESH/INVALIDATE still reports one terminal
`onSkipped(SUPERSEDED)`. The highest covered INVALIDATE is also the fallback removal:
when the winner's load yields nothing, that removal is the winning value event's degraded effect
(`afterRefreshDegraded`); when the policy refuses or fails the winner before a write, the covered
removal applies at its own version. Its effective version is resolved together with the winner's,
covered first in ascending order, before the first policy call: resolving it lazily after a refusal
could mint a stamp above a local write that landed while the winner was being decided, and the
fallback would then evict that newer write. The fallback still hard-removes a Worker-managed entry
when the batch carried an explicit INVALIDATE — serving the pre-invalidation value would contradict
an instruction the same batch already carried. Previously the reduce kept only the highest
covered INVALIDATE outside `covered`: lower covered INVALIDATEs lost their terminal callback,
and a refused value winner left the covered removal unapplied.

**A closed dispatcher does not re-classify an appended task.** The submission path checks
`closed` inside the per-key bin lock, but a task appended to an existing worker may be granted
and executed by that worker before the submitter's post-compute `closed` re-check. Returning
`false` then made `SyncReceiver` replay the already-applied `REFRESH` as a same-version
`INVALIDATE`, which the equal-version guard accepts and which erased the value the worker had just
written. A task appended to an existing worker therefore reports acceptance even when shutdown
wins the race; only a worker this call created (which never started) returns `false` and lets the
caller take its local fallback. Shutdown is allowed to drop a granted batch.

The batch carries no state of its own: no per-batch context, no deferral slot, no end-of-batch
callback. The list _is_ the state, and it dies with the call.

_Ruled out._ (A) Apply every message on arrival and let the version guards reject the stale ones:
correct, but the covered messages still pay their I/O and bin locks — the cost this reduction
exists to remove. (B) A per-batch deferral slot plus an end-of-batch callback: a deferral slot only
ever held the REFRESH (or the clear) that a later message would have covered anyway, and it needed
a context object, a role check on every handler method and a `finally` in the listener to settle
abandoned batches. (C) Sort inside `KeyDispatcher`: it is a generic ordered executor
shared with `WorkerListener` and would have to learn message types and override rules. (D) Compact
the same-key queue at enqueue time: the task a submission would replace may already be inside the
granted batch.

**Every clear shares one dispatch channel.** `INVALIDATE_ALL` and `INVALIDATE_PREFIX` dispatch
under one non-String key, because their cost is the L1 table itself: concurrent sweeps of
unrelated key families only competed for the same table and starved the per-key tasks. One channel
also makes them coalescable: the batch merges every clear's stamp into its accumulator and then
runs a single `entrySet` pass, judging each resident from the value the iterator already holds and
using `computeIfPresent` for the guarded removal (no separate `getIfPresent` before the bin lock, no
per-key `Applied` or flag allocation: one reusable outcome holder, reset before each key's mutation,
records the committed result because a contended compute can retry). Each rule keeps its own stamp:
collapsing a scoped clear
into the table-wide one, or two prefixes into their maximum, would evict entries written
legitimately after the lower-stamped clear. Ordering against per-key work is unaffected either
way — anti-resurrection is carried by `EntryLifecycle`'s watermarks, not by the dispatcher.
Owner: `SyncReceiver` (`CLEAR_DISPATCH_KEY`), `SyncContext.applyClearBatch`.

**A refusal is applied on the consumer thread, without hooks.** The sync plane acks before the
ordered dispatcher runs, so a message the dispatcher refuses (per-key queue full, global budget
exhausted, listener closing) would otherwise leave a stale L1 entry for its whole hard TTL. The
fallback therefore applies it immediately: a clear records its watermarks and kills the pre-clear
flights, then hands the table walk to the sweep executor (inline only when that executor refuses);
anything else is an O(1) in-memory invalidation. Neither touches the cluster loader or a user hook,
so the thread that must keep acking cannot stall. The clear's affected-entry count is committed
after each key's `compute` returns, because a contended bin can retry the remapping function; a
counter incremented inside it over-reports `afterClear`. Only an entry that was still live counts: an
entry past its hard deadline is removed and its warm task cancelled, but the clear did not take a
servable value away, and counting it inflated `afterClear` by every expired resident the sweep walked
past. The refusal path is one call — `fallbackEvict(SyncEvent)` — instead of rebuilding a batch,
a `Batch.Clear`, a `TreeSet` of stamps and a `ClearMarks` for a single message. Owner:
`SyncReceiver.onDispatchRejected`, `SyncContext.fallbackEvict` /
`dispatchClearFallback`, `sweep`.

**A refused first drive publishes no worker; a refused re-drive retires it.** `submit` hands the
new worker to the executor inside the same per-key `compute` that would publish it, so a concurrent
submit cannot append behind a cycle the executor has not accepted. A refused first drive leaves no
map entry and returns `false`, letting the caller apply its inline fallback. A refused re-drive is
submitted from inside the retire compute: it drains the next grant, and on rejection discards that
grant plus the queued tail, removes the worker and logs at WARN, so the key can be rescheduled. The
previous shape published the worker before `executor.execute`, so a submit racing the start window
could enqueue, return `true`, and lose its task when the creator's start was refused and `abandon`
discarded both. No scheduling flag is needed. The executor must not run a submitted task inline
(no `CallerRunsPolicy` or direct executor): the first submission and every re-drive hold the key's
bin lock, and an inline run would re-enter that key's `compute`. Owner: `KeyDispatcher.submit`,
`startWorker`, `submitCycle`, `run`.

**A close that wins after the executor accepts the first cycle still retires the worker.** `close()`
sweeps the map without the key's bin lock, so a worker accepted by the executor inside `submit`'s
compute can be published after that sweep. `startWorker` re-reads `closed` after the executor
call, and `submit` re-checks after the compute: a worker this call created is removed again and its
parked future is cancelled. Before both checks the worker stayed in the map with an uncancelled
jitter future after `close()` cleared it — the queued event remained pinned for the rest of the
jitter delay while the message had already been acked and its local invalidation fallback was
skipped. Owner: `KeyDispatcher.submit`, `startWorker`, `close`.

**Only an unclaimed first cycle is reported refused.** Retirement is unconditional on the map and
the parked future, but the boolean it reports also decides whether the caller applies its inline
fallback, and that fallback is destructive: it records a tombstone at the message's version and
removes the resident, so applying it over a batch that already ran erases the value the batch just
wrote and then refuses the redelivery at the same version. `submit` therefore refuses only by winning
`abortFirst` while `KeyWorker.firstState` is still pending; the worker thread claims that same state
(`claimFirst`) before it consumes its pre-granted batch. Every exit that drops a cycle — the top
`closed` gate, the merge compute, the second `closed` check — sits before the claim and leaves it
pending, so the refusing caller is right that the batch will not run; once the claim is won nothing
drops the batch and the caller is told the truth. A plain `started` flag cannot carry this: the
writer sets it after the reader has already loaded a stale value, so one interleaving still reports
`false` for a batch that runs. Owner: `KeyDispatcher.submit`, `startWorker`, `run`,
`KeyWorker.claimFirst`/`abortFirst`.

**The first batch is pre-granted; a queued tail is folded into it at the first cycle.**
`KeyWorker` is created with its first task already pre-granted in its `grantTasks` / `grantUnits`
fields, so a lone first task pays no grant `compute` before the consumer call. If submissions arrived
while the start-jitter park held it, the first cycle folds that queued tail into the same grant
under the bin lock, preserving the old coalescing (one consumer call, one sweep, one loader
read); a lone task still skips the compute. The `volatile hasQueued` flag is written under the
same bin lock and read by `run` outside it, so the first cycle can skip the merge compute without
touching the `ArrayDeque` off-lock; the deque itself never escapes the lock. The merge also clears
the worker's `first` flag under that lock, so a concurrent enqueue landing between the merge and
`run`'s volatile write cannot count the already-granted first task a second time against the
per-key bound. The previous helper read the non-thread-safe deque outside the bin lock: a stale
`false` skipped the merge and left a jitter-window burst for a later cycle. Every later batch is
drained and re-submitted at the end of
the previous cycle, inside the retire compute, so a sustained key costs one `compute` per cycle
instead of two and the executor's acceptance is atomic with the grant's publication. The first
cycle's `ScheduledFuture` is stored on the worker and cancelled by `close()`; the constructor
enables remove-on-cancel on a `ScheduledThreadPoolExecutor` and `close()` purges as a fallback, so a
parked worker does not pin its payload for the remaining jitter delay. An enqueue that completes
`maxTasksPerCycle` does not cancel the park to drive the batch early: the park is bounded by
`jitterMs` (50 ms by default), so a full first batch waits out the remainder and the first cycle
still folds the queued tail into one grant (up to `maxTasksPerCycle`). The previous shape cancelled
the parked cycle and submitted it immediately; a refused immediate submission then had no driver
left for the worker,
so it discarded the grant and every queued task — including the messages whose `submit` had already
returned `true`, which therefore never received their one terminal callback. Only the task that
completed the batch reached the caller's rejection fallback. The `grantTasks` reference is cleared as soon
as the cycle takes it: keeping it through the consumer's synchronous load and the next park pinned every payload
in the dispatcher. The worker also implements `Runnable`,
so a cycle submission allocates neither a closure nor a wrapper. `close()` resets the global unit
counter with the map that held the queued weight; an in-flight `run` therefore skips its `finally`
subtraction when `closed` is set. The check and the subtraction are not atomic, so a settlement can
still race the reset; that value is unobservable because no admission reads the counter after close
(see [Ruled Out](ruled-out.md#sync-versioning-and-ordering)). Owner: `KeyDispatcher.KeyWorker`, `run`, `close`.

**Per-key FIFO with batched consumption.** `KeyDispatcher` runs up to
`maxTasksPerCycle` same-key tasks per submission and yields a busy key so other keys progress.
Queue management is one atomic `compute` per operation (no orphan-queue race by construction);
weight is `1 + (frameSize >> 10)` per task, bounded per key and against one global unit budget, and
an over-cap submission is rejected at the door rather than queued and later discarded. Control
submissions (a COOL, a clear, an `INVALIDATE`) skip the global budget: an O(1) message that repairs
the state a `REFRESH` burst created must not be locked out by it. A granted batch is handed to the consumer as
one list — the boundary the reduction above works on. The constructor rejects a non-positive
per-key bound, per-cycle cap or global pending budget, and `submit` rejects a null key/task before
admission: a zero cap grants an empty batch forever, a zero bound refuses every task behind the
pre-granted first one, and a zero budget silently refuses every non-control task. The budget check
subtracts the task weight from the cap instead of adding it to the sum, so a configured budget near
`Long.MAX_VALUE` cannot overflow into admission. Both the first-merge compute and the retire compute
return the map's current worker unchanged when it is no longer this worker, so a successor is never
deleted as a side effect of the old cycle finishing. A consumer failure is reported through
`ZetaErrorListener`; a fatal `Error` retires the key (dropping its queued tail) before
propagating, and an `InterruptedException` found in the cause chain restores the thread's interrupt
flag.

**No I/O while holding a Caffeine bin lock.** The load runs outside the mapping function;
`compute` only stores the already-loaded value. A loader or transport call inside `compute` would
hold a per-bin lock across network latency and serialize every key hashing to that bin. This is
why the read path takes its stamp before the load and commits afterwards.
