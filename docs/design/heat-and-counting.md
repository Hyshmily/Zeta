# Heat Plane, Access Counting & WaveCounter

[← Design Decisions Index](../design-decisions.md)

Cluster vs. local heat leases, access counting, HeavyKeeper TopK sketch, and the WaveCounter counting engine (`common/heat`, `common/hotkeydetector`, `common/counter`).

## Contents

- [Heat plane](#heat-plane)
- [Access counting](#access-counting)
- [Sketch](#sketch)
- [Counting engine (WaveCounter)](#counting-engine-wavecounter)

## Heat plane

**Heat is a lease, not an entry state.** A HOT/COOL decision installs or revokes a `HeatLease` in
`HeatDirectory`; the data plane never observes it. The 2.0 model removed the per-entry
`DecisionStamp`, the NORMAL/HOT/COOL state machine and the hot TTL rewrite. Carrying a decision on
the value forced every load, write, refresh and peer apply to preserve it, and one missed copy
silently changed which lifetime a key ran under — the failure that let a 5-minute declaration serve
for an hour once traffic rose. A lease keeps that contract in one table, so the read path has no
heat branch at all and a plain hit pays one L1 lookup. Owner: `HeatDirectory`, `HeatView`,
`HotKeyCache`.

**A dead Worker must stop costing a full table scan, and a mid-sweep restart or concurrent grant
must not hide its own leases.** `trackedEpochs` maps each Worker to a `TrackedWorker` holding its
lowest granted epoch (`minEpoch`) and the lowest epoch granted during the current sweep
(`minEpochDuringSweep`); `cleanUp` short-circuits with zero allocation when every tracked epoch is
still current. Before sweeping `clusterLeases`, `cleanUp` resets `minEpochDuringSweep` for every
tracked Worker; the re-anchor comes from the sweep itself, recording the minimum epoch of surviving
leases per Worker, and from any concurrent grant folded into `minEpochDuringSweep`. A Worker is
dropped only when both are empty, and `minEpoch` becomes the lower of the two. Failure it prevents: nothing in production calls
`HealthView.removeRecord`, so a dead or scaled-down Worker's epoch never returned `UNKNOWN`, and
after the first death the short-circuit could never hold again — every 5 s walked the whole lease
table for the life of the process while dead HOT leases crowded out healthy ones. Re-anchoring from
a fresh health probe also lost a restart that landed between two probes, and the earlier
`ConcurrentHashMap<String, Long>` `merge(workerId, newEpoch, Math::min)` + `remove(workerId,
seenEpoch)` suffered an ABA race: a newer-epoch grant arriving mid-sweep left `minEpoch` unchanged,
so `remove(workerId, seenEpoch)` dropped the Worker from tracking while its live newer-epoch lease
stayed in `clusterLeases` permanently. Recording the sweep-window minimum epoch makes sweep
re-anchoring linearizable and ABA-free. Owner: `HeatDirectory.cleanUp`, `HeatDirectory.trackEpoch`.

**A COOL from a dead incarnation is judged dead before it is judged stale.** `revoke` probes the
sender's incarnation first and only then consults `VersionGuard`. Failure it prevents: a Worker
rolling from epoch 5 to 6 sends an in-flight COOL(5) after a HOT(6) has been applied; the version
guard saw an epoch regression, bumped `EPOCH_REGRESS_SKIPS` and reported `VERSION_STALE`, so
operators chased a phantom "lost epoch file" while the real cause was a dead sender. `revokeAbsent`
re-judges liveness inside its bin lock for the same reason: the caller's walk and the tombstone write
are separate instants, and a Worker that restarted between them would get a COOL tombstone owned by
an incarnation no later decision can outrank. Owner: `HeatDirectory.revoke`,
`HeatDirectory.revokeAbsent`.

**The lease table owns decision ordering.** `HeatDirectory.grant`/`revoke` run one per-key
`compute` that compares the incoming `DecisionStamp` under `VersionGuard.shouldSkipForWorker`
(same node: epoch first, then version; a different or anonymous node: arrival order, because both
counters are node-local). A grant over a live HOT lease — a repeat broadcast, or another live
Worker taking the shard — is idempotent and reports `newlyHot = false`, which lets a listener
distinguish a first grant from a repeat broadcast. A grant over a cold key, or over a lease whose
incarnation is gone, reports `newlyHot = true`: the key was not hot while its owner was gone
(`isClusterHot` reports a dead lease as cold), so the takeover is a first grant again. A lease whose
issuing incarnation is gone is not hot: `isClusterHot` identity-removes it and reports the end, so
a dead Worker cannot keep a key prewarmed. Owner: `HeatDirectory`, `VersionGuard`.

**A decision from a dead incarnation never installs a lease.** `grant` first checks the incoming
stamp against the health view, exactly as `isClusterHot` checks a resident one. Without that check,
a HOT left in the queue when a Worker restarts or dies installed a lease and returned
`newlyHot = true`; `WarmGate.prewarm` (via `HotContext.prewarm()`) then called `isClusterHot`, which pruned the lease and queued
`onCool(CoolEvent(..., INCARNATION_DEAD, false))` on the notification executor while the dispatcher
thread was already running `HeatListener.onHot`. The two callbacks could arrive cool-first, leaving
the caller's hot state permanently set for a key no Worker owns. A skipped incoming decision is reported through
`HeatListener.SkipReason.INCARNATION_DEAD` and never reaches the handler or the listeners. Owner:
`HeatDirectory.grant`, `WorkerListener.applyDecision`.

**A COOL leaves a tombstone, not an absence.** `revoke` writes a short-lived COOL record
(default 60 s) because version ordering needs a resident
stamp: deleting the record would make a late HOT below the COOL's version look like a first grant
and resurrect the lease. The tombstone expires only after the Worker's in-flight decision window,
measured from its grant time; a `compute` that returns the resident instance must not re-arm the
full window on every duplicate COOL. A cross-node COOL is refused while a different, live
incarnation still owns the key on the consistent-hash ring — for a HOT lease **and** for a COOL
tombstone, because overwriting another owner's tombstone would let an older HOT from that owner
pass the version guard and resurrect. A COOL from an already-dead incarnation never revokes a live
lease: only a same-node, same-epoch HOT lease is pair-closed with `INCARNATION_DEAD`, the one case
where the dead COOL is the last chance to emit the matching `onCool`. The ring rebuild runs before
the compute — unconditionally on every cross-node COOL so `WARMING -> ACTIVE` transitions of
already-present Workers are never missed (see the cross-node reconcile entry below) — so the bin
lock never walks the health view. Owner: `HeatDirectory.revoke`, `HeatDirectory.isStaleCrossNodeCool`,
`HeatDirectory.reconcileRingForCrossNodeCool`.

**A COOL or a takeover over a dead incarnation still ends the lease, on the dispatcher thread.**
When the resident HOT lease belongs to a Worker incarnation that is already gone — or to a newer
epoch of the same node — the COOL still replaces the record with its tombstone, and `revoke`
returns the ended lease with `INCARNATION_DEAD`. A HOT that replaces the same dead lease returns it
in `LeaseOutcome.endedLease`. Caffeine sees either replacement as `REPLACED` and never fires its
removal listener, so without the returned lease the business side that received `onHot` for the
dead grant would never receive the matching `onCool` — a permanent leak in the caller's hot-state
bookkeeping after a Worker crash. `WorkerListener` emits the end synchronously and in order: before
the new grant's `onHot` for a HOT, and alongside the COOL's own handler call for a COOL. The
previous shape handed the end to the passive-end executor, and that queue could run after the
dispatcher had already delivered the new grant's `onHot(HotEvent(..., newlyHot = true, ...))`; a listener keyed by
"currently hot" then deleted the fresh state. Keeping both callbacks on the per-key dispatcher
thread makes the order a property of one call instead of two pools racing. Owner:
`HeatDirectory.grant`, `HeatDirectory.revoke`, `WorkerListener.applyDecision`.

**COOL revokes spending, never the entry.** A COOL decision ends the cluster's permission to spend
a background load; it does not evict the resident or shorten a deadline. Evicting on COOL would
throw away a valid value and send every node's next read back to the source exactly when the
cluster decided the key is cooling; shortening a deadline would let a detection signal override
the caller's freshness contract. It does drop a renewal task whose keep-warm trigger no longer
accepts any live heat signal (`CoolContext.cancelKeepWarmIfCold`): a cluster-only key that
received a COOL, or whose Worker died and was passively pruned, must not keep renewing without a
real access, while a key still locally hot for `LOCAL`/`ANY` keeps its task. The lease-end observer
`HeatListener.onCool` fires only when the COOL actually ended a HOT lease
(`LeaseOutcome.endedLease`), so a COOL for a key this node never held — or one already past its
lease — does not trigger spurious lease-end cleanup. `HeatPolicy.onCool` is the decision hook
and runs for every applied COOL, including one that only wrote a tombstone: it reports "the cluster
no longer considers the key hot", and a handler that cleans up its own `onHot` state must track
whether it created one. A lease pruned by `isClusterHot`, size eviction or tombstone expiry is
reported through the passive executor and cancels the same cold renewal.
Owner: `WorkerListener.applyDecision`, `HeatPolicy.onCool`, `CoolContext.cancelKeepWarmIfCold`,
`KeepWarm.cancelIfCold`, `HeatDirectory`.

**A repeated HOT is not a new heat event.** `WorkerListener` puts `newlyHot` from the lease table on
the decision's context, and the default handler prewarms only when `newlyHot()` is true and the
decision is not a connect-time snapshot. A repeat broadcast or a shard takeover over a live lease must
not spend a load: with `keepWarm = OFF` it bypassed the pattern's opt-out, and for a key the source
returns as absent it re-ran the loader on every broadcast. A snapshot is different for a live
resident: the key may have been read while this instance was disconnected, so the lease arrives over a
resident that has no renewal task. The default handler therefore still calls `armKeepWarm()` for
`fromSnapshot() && hasLiveEntry()` and skips only the prewarm; skipping the whole snapshot left that
key without renewal until a later read tide, and a low-traffic key expired under the lease the Worker
had just granted. The listener hook `HeatListener.onHot(HotEvent)` (carrying `(lease, newlyHot, fromSnapshot)`) still observes every
applied HOT, so business state that needs the decision itself keeps full visibility. Owner:
`WorkerListener.invokeHotPolicy`, `HeatPolicy.onHot`.

**Keep-warm is a local hard renewal.** `KeepWarm` schedules one task per key and, when it fires,
reloads through the loader `KeyPolicyStore.resolveForKeepWarm(key)` answers at that moment and
stores a fresh value under the entry's own declared hard/soft durations; it never extends the old
value's deadline and never broadcasts. The task is armed from the earlier of the two deadlines, minus a lead and jitter.
The lead is capped at `min(lead-max-ms, window / 4)` with a floor of `min(1 s, that cap)`, so the
lead plus its jitter consumes less than 3/8 of the window; the earlier fixed 1 s floor turned a
one-second window into a renewal every 200 ms (the old `window - lead - jitter` went negative and
was clamped to the floor). The task is skipped when the window is below `min-window-ms` or the
deadline is permanent. At fire time the task re-checks the resident: the entry must still exist,
still carry the task's `dataVersion`, still be logically valid, and still match the keep-warm
trigger, so a write, a peer value or an invalidation that landed while the task waited wins.
Re-resolving the loader is what makes a runtime policy update take effect instead of
renewing through the loader captured when the task was armed; a synchronous rejection from
`renewHard` releases the task slot so the key can be re-armed. A resident whose `dataVersion`
moved without a scheduler offer (a peer write or a soft refresh) is re-armed against the new
resident instead of dropping renewal, and a peer-driven removal cancels the key's task. Owner:
`KeepWarm`, `DefaultBackgroundRefresher.renewHard`, `SyncContext`.

**A write carries read evidence forward only within one renewal window.** A value write on a key
with an armed task starts a new cycle bound to the new version, but it is not a read: the task
copies the previous cycle's `lastReadMonoMs` and keeps that cycle's `armedAtMonoMs`, so the
inherited read still satisfies the gate. Starting the new cycle at `now` would make the read
predate it and the key would be dropped as "no local read" merely because a write replaced the
entry first. The copy expires after one renewal window (`nowMono - lastReadMonoMs <= delayMs`):
without that bound a steady write stream — a peer PUT every few seconds — kept a read from hours
earlier satisfying the gate forever, so a key this instance had long stopped serving renewed on
every write. The read tide also compares the resident's `dataVersion` with the task's; a soft
refresh or a peer write can install a shorter window while the old task still waits for the old
deadline, and re-arming from the tide is the only point that sees the new version early enough.
Read evidence only ever moves forward: `WarmTask.recordRead` max-merges it under a `VarHandle` CAS,
because one tide carries a single sample for the whole batch while a task replaced mid-walk is
already armed by a newer cycle — writing the batch's older sample over that newer read pushed the
evidence back before `armedAtMonoMs`, and the next fire dropped a key that had just been served.
Owner: `KeepWarm.scheduleWithPolicy`, `KeepWarm.onReads`, `KeepWarm.WarmTask`.

**A cancelled cycle leaves nothing behind.** A task can be dequeued before its cancellation lands,
so `cancel(false)` returns `false` and the body still runs; the task therefore carries a
`cancelled` flag that `fire` reads, and every rescheduling point re-checks ownership with
`tasks.remove(key, task)` instead of removing blindly. Rescheduling from the completion of a task
the application already cancelled or replaced armed a new cycle for it — a "zombie renewal" that
kept a deleted or cooled key loading. The re-arm signal is `WarmSignal.RENEW`, never `READ`: a
renewal settling is not evidence that this instance served the key, and feeding the completion
back as a read let a cluster-only key renew forever with no reader. The scheduler runs with
`removeOnCancelPolicy`, because every write, peer PUT, soft refresh and invalidation replaces the
task, and a cancelled future otherwise stays in the delay queue with its task and key until the
original deadline. A task is also dropped when the new version declares a lifetime that must not
be renewed (permanent, or a window below `min-window-ms`), when the resident is gone, and when the
key's resolved pattern no longer matches keep-warm; a task whose bound version merely expired is
kept, because
its renewal may be in flight at that instant and `onReads` cannot tell the two apart.
`destroy()` clears the map and then cancels unconditionally: an arm racing it may find the entry
already cleared, so a `remove(key, task)`-guarded cancel would skip on exactly the interleaving that
needs it and leave the future and its captured task in the delay queue for the rest of the window.
Owner: `KeepWarm.fire`, `KeepWarm.onReads`, `KeepWarm.scheduleWithPolicy`, `KeepWarm.WarmTask`,
`KeepWarm.destroy`.

**A cluster-triggered renewal needs a real read.** A cluster lease alone is not evidence that this
instance serves the key: every instance receives the same HOT broadcast, and a lost COOL is never
replayed. A task armed by `WarmSignal.HEAT` therefore starts with no read evidence and fires only
if a read for that key arrived after the task was armed (`lastReadMonoMs >= armedAtMonoMs`, fed by
`AccessCounter`'s tide through `ReadObserver`). Local-TopK membership is its own evidence, because
the detector counted real reads. Without the gate, a node that received HOT for a key it never
serves would reload it until the lease ended — one background load per idle node, multiplied by
every hot key. Owner: `KeepWarm.fire`, `KeepWarm.onReads`, `AccessCounter`.

**Detection never pays for a framework load.** `HotKeyCache.warmAsync` and the keep-warm renewal
call the loader directly and store through the guarded write path; they record no access, so a
prewarm or a renewal cannot manufacture heat on the node that performed it. The prewarm path is
non-blocking: the prewarm caller submits the reader and attaches to the flight's completion stage
instead of waiting on an executor thread the reader may need. The prewarm trigger (`HeatTrigger`)
only decides whether a load may be spent; it is not an access record. Owner:
`HotKeyCache.warmAsync`, `SingleFlight.loadAsync`, `HeatContext`. This is also why the context
exposes actions and heat queries but never the pattern loader: a caller that could call
`loader.reload` itself would run the load on the dispatcher thread, outside SingleFlight and the
version guard.

**The renewal is value-only; the loader is pattern-scoped.** `KeyPolicyRegistry.pattern(...)` declares a
prewarm trigger, a keep-warm trigger, an optional loader and a static TTL; `KeyPolicyRegistry`
resolves them with `YAML override > programmatic registration > nearest wider prefix > global
default`. Keep-warm is independent of the soft TTL: a hard-only pattern can renew, and a positive
soft window alone does not authorize spending. Coupling the two made a soft-TTL edit silently switch
renewals on, so a pattern that wants one declares `keepWarm` (or inherits the global trigger).
`KeepWarm` asks `resolveForKeepWarm`, which runs the complete longest-prefix resolution before it judges the
trigger — a trigger scan over only the active prefixes would let `"users:vip:*"`'s `OFF` be
bypassed by its parent (see [Key policy resolution and background warming](annotations-and-warming.md#key-policy-resolution-and-background-warming)). Owner:
`KeyPolicyRegistry`, `KeyPolicyStore`, `Ttl`, `KeepWarm`. The shipped shape declared the two
triggers on `@ZetaCached` and resolved them by namespace; a flat key has no derivable namespace at
startup, so pattern declarations moved to `KeyPolicyRegistry` while `@ZetaCached` exposes
`prewarm`/`keepWarm` (default `INHERIT`, requiring an explicit `pattern` when non-`INHERIT`) that
register into the same `KeyPolicyStore`.

**Every decision is sent once, and a same-incarnation batch is reduced.** `WorkerBroadcaster`
publishes each HOT or COOL exactly once; the receiver's version guard makes a late duplicate
harmless, so no per-key retry chain exists. `WorkerListener.dispatchBatch` first checks whether the
whole batch comes from one Worker incarnation — node id **and** epoch. Only then can it fold, and it
folds against the same live-stamp rule
`grant` uses: a lease whose incarnation is gone contributes no stamp, so a decision from the new
incarnation is not dropped as stale by the dead one's version. A same-type run keeps the last
decision; a COOL takes the place of the HOT before it **and of the COOL before that HOT**, leaving
at most one COOL followed by one HOT. Dropping only the HOT left `[COOL(v2), COOL(v4)]` from
`[COOL(v2), HOT(v3), COOL(v4)]`, and the second COOL found the tombstone the first had written:
the business `onCool` ran twice for one hot cycle while the receiver neither prewarmed a key it was
about to cool nor ran `onHot` three times for three versions. The covered decision is reported as
`SUPERSEDED`; the version-stale one as `VERSION_STALE`. The fold lives directly in
`dispatchBatch` as two locals (`cool`, `hot`) because its result shape is fixed at
`∅ / [COOL] / [HOT] / [COOL, HOT]`; a list and its remove/set branches allocated on every batch for
a value that never grows past two. Mixed-node, mixed-epoch or anonymous runs are applied sequentially, because
both the version comparison and the ghost-COOL guard depend on which incarnation owns the resident;
a batch spanning a restart carries two version spaces that both restart at 1. Folding
`[HOT(v2, epoch 1), COOL(v1, epoch 2)]` kept the COOL as the newer decision and reported the HOT as
covered, so the key stayed cold although the restarted Worker had just granted it — the new
incarnation's own HOT was lost to a version space that had already ended. Only a batch from one node
id **and** one epoch is comparable; every other batch reaches `HeatDirectory`'s incarnation and
version guards decision by decision.
A dispatch-refused COOL is applied inline on the consumer thread (no loader, no user handler),
while a refused HOT is dropped: its prewarm must not run on the report-consumer thread. The listener
fan-out also checks `listeners.isEmpty()` before allocating a hook lambda, so a deployment with no
observer pays nothing per decision. Owner: `WorkerListener.dispatchBatch`,
`HeatDirectory.liveStampOf`.

**`HeatLease` is a final class: only HOT leases circulate, and time is an age.** As a record it
published `isHot()`/`isCool()` and the raw `grantedAtMonoMs`, so a listener could hold a COOL
tombstone — pure table bookkeeping, never a lease — and read it as a heat fact, and it could subtract
a node-local monotonic sample from a clock of its own and get a number that looks comparable across
nodes and is not. A COOL tombstone now stays inside `HeatDirectory` (`hot()` / `cool()` /
`grantedAtMonoMs()` are package-private) and `age()` answers the only cross-safe question. Owner:
`HeatLease`, `HeatDirectory`.

**Measured layout (`HeatLease`).** Windows 11 (`10.0.29728`, `AMD64`), JDK `21.0.11+9-LTS-211` (HotSpot 64-bit, mixed mode, sharing; default VM flags aside from explicit oops mode), JOL 0.17 `ObjectLayoutAudit` over `benchmark/target/benchmarks.jar`:

| Mode                               | Instance Size (B) | Header (B) | Internal Gaps (B) | External Gap (B) | Key Offsets / Padding                           |
| ---------------------------------- | ----------------: | ---------: | ----------------: | ---------------: | ----------------------------------------------- |
| `-XX:+UseCompressedOops` (ref 4 B) |                32 |         12 |                 0 |     4 (`28..32`) | `key@12(4), grantedAtMonoMs@16(8), stamp@24(4)` |
| `-XX:-UseCompressedOops` (ref 8 B) |                40 |         12 |      4 (`12..16`) |                0 | `grantedAtMonoMs@16(8), key@24(8), stamp@32(8)` |

Compressed oops packs `key` into the 4 B header hole (`28..32` external alignment gap); uncompressed oops aligns `grantedAtMonoMs` at `16` and leaves a 4 B internal gap at `12..16` for a 40 B instance.

**`HeatListener` receives typed `HotEvent` and `CoolEvent` records.** Previously `onHot` / `onCool`
took positional parameters (`(HeatLease, boolean, boolean)` / `(HeatLease, EndReason, boolean)`, and
earlier `(WorkerDecision, boolean)`), so callers could easily swap or misread adjacent `newlyHot`
and `fromSnapshot` booleans and adding any field broke every listener override. `onHot(HotEvent)`
and `onCool(CoolEvent)` wrap `HeatLease`, `boolean newlyHot` / `HeatLease.EndReason reason`, and
`boolean fromSnapshot` in immutable records with `Objects.requireNonNull` validation and
`key()`/`stamp()`/`inPrefix()`/`stripPrefix()` convenience delegates; passive ends (eviction, dead
incarnation) report `fromSnapshot = false` because this node observed the end live rather than
reconciling missed history. Owner: `HeatListener`, `HeatListener.HotEvent`,
`HeatListener.CoolEvent`, `WorkerListener`.

**A cross-node takeover is applied in arrival order, not folded.** Folding
`[HOT(newOwner, v1), COOL(newOwner, v2)]` into the COOL alone leaves the resident lease with the old
owner, and `HeatDirectory.revoke` then refuses that COOL as a ghost while the ring still routes the
key to the old node — the old lease survives and the key stays hot on a node that no longer owns it.
When the live lease belongs to a different incarnation than the batch, the batch runs verbatim so the
HOT moves ownership first. Owner: `WorkerListener.applyDecisions`.

**The ghost-COOL ring reconcile runs unconditionally on cross-node COOL and checks `isOwner`.**
On any cross-node COOL (`!owner.equals(sender)`), `reconcileRingForCrossNodeCool` calls the
lock-free, allocation-free-when-unchanged `ring.rebuildIfPossible(healthView)` unconditionally in
the lock-free pre-check (never inside the entry compute, where walking the health view would stall
unrelated bin operations) so a `WARMING -> ACTIVE` transition of an already-present node is never
missed. The in-compute re-check reads the published snapshot and captures the refusal reason so one
COOL performs one ownership probe and emits one ghost line. `isStaleCrossNodeCool`
uses `ConsistentHashRing.isOwner(key, ownerNode, healthView)`, returning `true` for any routable
`WARMING` node encountered clockwise before the first routable `ACTIVE` node OR that first `ACTIVE`
node itself. Failures prevented: during `N -> N+k` warm-up, checking only node presence missed
state flips, and checking only the first warming node let an old owner's cross-node `COOL` revoke a
newly activated Worker's live `HOT` lease when its `ACTIVE` heartbeat was delayed or dropped.
Same-owner `COOL` still revokes normally so genuinely cold keys never leak zombie leases. Previous
shape: checking `!nodes.contains(owner) || !nodes.contains(sender)` and
`ownerNode.equals(ring.locateNode(key, healthView))`. Owner:
`HeatDirectory.reconcileRingForCrossNodeCool`, `HeatDirectory.isStaleCrossNodeCool`,
`ConsistentHashRing.isOwner`.

## Access counting

**The unreported-read buffer drains into growing arrays, not a fixed-length copy.** A read whose
`GetPolicy.report` is `false` is buffered in `localOnlyReads`, which the tide swaps for a fresh map
before draining. A read thread that loaded the old map just before the swap can still insert into
it, so the drained map may be larger than the size sampled before the walk. Failure it prevents: the
drain used to size `String[]`/`long[]` from `drained.size()` and index the tail, so one such insert
threw `ArrayIndexOutOfBoundsException` on the tide thread — the exception escaped `onTide`, aborting
that entire tide: no sketch ingest, no read observation and no Worker report for the window, while
the growth that caused it repeated on the next tide. The buffer is also capped at
`maxAccumulatedKeys` (16,384, the detector accumulator's own bound): a high-cardinality burst of
unreported reads otherwise grew it without limit, because nothing ever evicted a key — the map is
only replaced, never shrunk. A new key past the cap is dropped for this window only; its counts
belong to a tide that was already full. Each entry is a `LongAdder`, not an `AtomicLong`: this is the
one counter a cache hit touches, so a single hot key's unreported reads were a cache-line CAS storm
on the read path, while the adder's uncontended base field costs the same as the atomic it replaced.
Owner: `AccessCounter.record`, `AccessCounter.drainLocalOnlyReads`.

**Every served read counts once.** `AccessCounter` owns a single `WaveCounter`. Each tide
feeds the reporter's batch; once `zeta.detector.interval` (500 ms) has elapsed, or a tide reaches the
accumulator's key cap, the residual accumulator and that tide go into `HotKeyDetector.ingest`.
Before this, the read path appended to two counters with
two hashes, two thread-local lookups, two capacity decisions and two independent reservoir caps
that could disagree — one pipeline admitting a key the other dropped.

**Tag-mode routing belongs to the counter.** `AccessCounter.record(cacheKey, count, TagMode)` owns the
three-way switch (`RECORD`, `DETECT_ONLY`, `REPORT_ONLY`), and `HotKeyCache.recordAccess` calls it
directly. The previous shape decomposed the mode into two booleans in the dispatcher and rebuilt the
enum's meaning with nested `if`/`else` — a new mode could silently fall through to the merged read
path, and the routing rule lived away from the class whose documentation describes it. `TagMode.SILENT`
was withdrawn rather than kept as a fourth arm: skipping both local detection and Worker reporting
made `zeta.tag(key, TagMode.SILENT)` a silent no-op at the public facade while still paying boundary
validation and dispatch. Owner: `Zeta.TagMode`, `AccessCounter.record`, `HotKeyCache.recordAccess`.

**A tag batch is validated once and routed as one shape.** `Zeta.tagAll(Map, TagMode)` copies while
validating (non-blank key, positive count, non-null mode) and hands one snapshot to
`AccessCounter.recordAll`. The collection overload does the same in one pass: it validates each key
and merges duplicates into one ordered map, then records. Failure it prevents: the collection form
used to fold into `tagAll(Map, TagMode)` and that method copied again, so one batch allocated two
`LinkedHashMap`s and walked the keys twice. The reverse direction is worse than wasted work —
`Map.copyOf` in the inner copy reordered the batch, and the caller's order is what makes a
duplicate-heavy tag batch reproducible. Owner: `Zeta.tagAll`, `DefaultZeta.tagAll`.
`RECORD` iterates the shared reservoir, `DETECT_ONLY` hands the map to `ingest`, and `REPORT_ONLY`
publishes it as one batch. Single-key tagging uses the same mode switch, so the two entry points
cannot diverge in routing. Failure it prevents: a batch that drops a bad row (or a zero count) and
applies the rest, N direct sketch updates or N single-key reports from one caller batch, and a
concurrent map mutation injecting an unchecked row after validation. The former public surface
exposed three non-intersecting overloads (`tag(key)`, `tag(key, mode)`, `tag(key, count)`) with no
batch form; a caller needing both axes had to pick one. Owner: `Zeta.tagAll`, `DefaultZeta.tagAll`,
`AccessCounter.recordAll`.

**The tide period and the sketch cadence are two clocks.** The tide base uses the fixed
`zeta.report.interval` (default `50ms`, bounded by `TidePacer`'s backlog ramp and empty-tide ladder);
the sketch cadence is the fixed `zeta.detector.interval` the accumulator checks on every tide.
Detection must not follow a reporting slowdown — a slow report interval would otherwise slow TopK
admission with it. The configured interval is a floor, not a ceiling: a tide slower than it
stretches the ingest with it.

**`KeepWarm.WarmTask` packs state to stay within 64 bytes under compressed oops.** Packing mutable
state and retry count into one `int` (`stateAndRetries`) next to five `long` timestamps/version and
two references cuts per-armed-key heap overhead under large hot-key sets without adding an external
wrapper object. Dual-mode JOL audit (`mvn -q -DskipTests package -pl benchmark -am` then
`python scripts/run_jol_audit.py`, which runs `ObjectLayoutAudit` with `-Djol.magicFieldOffset=true`
under `-XX:+UseCompressedOops` and `-XX:-UseCompressedOops`) — setup: Windows 11 (`10.0.29728`,
`AMD64`), Java HotSpot 64-Bit Server VM `25.0.2+10-LTS-69`, `jol-core` `0.17`, `12 B` object header,
`4 B` compressed class pointer, `8 B` object alignment; observable: instance size and internal/external
alignment losses in bytes:

| JVM mode                 | Ref size (B) | Total (B) | Header (B) | Internal / external loss (B) | Field layout (`name@offset(size)`)                                                                                                                                         |
| ------------------------ | -----------: | --------: | ---------: | ---------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `-XX:+UseCompressedOops` |            4 |        64 |         12 | 0 / 0                        | `stateAndRetries@12(4)`, `dataVersion@16(8)`, `hardExpireAtMs@24(8)`, `targetDeadlineMs@32(8)`, `armedAtMonoMs@40(8)`, `lastReadMonoMs@48(8)`, `key@56(4)`, `future@60(4)` |
| `-XX:-UseCompressedOops` |            8 |        72 |         12 | 0 / 0                        | `stateAndRetries@12(4)`, `dataVersion@16(8)`, `hardExpireAtMs@24(8)`, `targetDeadlineMs@32(8)`, `armedAtMonoMs@40(8)`, `lastReadMonoMs@48(8)`, `key@56(8)`, `future@64(8)` |

Finding: the 64-byte bound holds with `-XX:+UseCompressedOops` (zero wasted bytes); with
`-XX:-UseCompressedOops`, the two uncompressed references (`key`, `future`) add 8 bytes for a
72-byte instance (still 0 B internal and 0 B external loss). All padding presence and >= 64 B
separation checks on `WaveCounter.Reservoir` and `WaveCounter.Ceils` passed in both modes.
Owner: `KeepWarm.WarmTask`.

**Without a reporter the accumulator is still the cadence bridge.** The tide base is the detector's
cadence, but the pacer is not a fixed batch: under a scan it compresses the tide toward 50 ms to
drain the reservoir. Direct-ingesting every no-reporter tide therefore handed the sketch up to 10x
the configured ingest rate exactly during the burst the accumulator exists to batch. The accumulator
is now allocated unconditionally. The old reason for not allocating it — every tide fired 1 ms early,
was judged "not due", copied up to 16,383 keys into the residual and armed a 1 ms flush, repeating
every cycle — is closed by a 2 ms clock-granularity slack on the due check while nothing is
buffered: the steady-state 500 ms tide is still ingested directly in its flat form (zero copy), and
only genuinely early burst tides are merged. Owner: `AccessCounter.mergeIntoSketches`,
`AccessCounter.DETECTOR_DUE_TOLERANCE_MS`.

**The sketch kernel owns key validity.** `HeavyKeeper` throws on a `null` key and treats the empty
string as a legitimate one; `HotKeyDetector` is the cache-side edge that maps `null`/blank to
`AddResult.cold()`. The tide's batch ingest skips a null key instead of discarding the whole
flush, while the public batch API still fails fast like the single-key path. Keeping the policy in
one place is what lets `hotkeydetector` drop its dependency on `cache.CacheKeysPolicy`.

**The detector accumulator is a primitive dense table, not a boxed map.** The residual between two
sketch ingests used to be a `HashMap<String, Long>` filled with `merge(key, count, Long::sum)` on
every tide: at a 50 ms cadence and a few hundred thousand reads per second that is the same number
of `Long` allocations and `HashMap.Node` allocations per second, on the thread that also builds the
snapshot, and the sketch immediately unboxes every one of them in `ingestBatch`. `AccessCounter`
now keeps two dense arrays (`String[] keys`, `long[] counts`) over a primitive index
(`int[] entry + 1`, `0` = free): a merge is one hash and a few compares, a hit adds into the
`long[]`, and the flush hands those arrays to `HotKeyDetector.ingest(String[], long[], int)` with
no copy and no boxing. The table stays at most half full, so a probe always meets a free slot — and
because of that, a merge probes before it grows: doubling on `size == keys.length` before the probe
rehashed the whole table on the first sight of an _already present_ key whenever the working set
settled exactly on the current capacity (1024, 2048, 4096), which a tidal hot set does every burst.
Growth now happens in the one branch that inserts a key the probe did not find.
Owner: `AccessCounter.DetectorAccumulator`, `AccessCounter.flushBatch`.

**The accumulator stays bounded under a scan.** The detector-side buffer's 16,384-key ceiling is a
flush trigger: crossing it hands the merged batch to the sketch immediately, and a single tide
that alone reaches the ceiling is handed over directly instead of being merged (the reporter
reservoir can carry up to 100,000 keys). The post-merge check is deliberate — a stable hot set
overlaps almost completely, so a pre-merge sum would flush every other tide at twice the sketch
update cost — and it lets one merge overshoot by at most the snapshot's own size. A flush replaces the
buffer only when the flushed batch exceeds the burst watermark, instead of only calling `clear()`:
the dense arrays are retained by `clear()` (only the keys above `size` are nulled and the index is
zeroed), so a scan burst would otherwise pin its peak arrays for the process lifetime, while
replacing at the initial capacity made steady-state cardinality grow them again every cadence. A
small batch just clears the reused buffer.

**The detector is not a `TopK` bean.** It used to implement the interface while delegating every
call to the `HeavyKeeper` bean, so `List<TopK>` injection saw the same sketch twice and decayed it
twice per tick. Queries now inject `TopK`; writes enter through the detector, and it also owns
the lenient membership probe `contains(...)`, but it deliberately does not implement the interface.

**Per-key tag modes leave the merged tide.** The tide cannot split per key, so
`DETECT_ONLY` adds synchronously to the sketch and `REPORT_ONLY` publishes a single-key batch.
Both are rare, opt-in paths.

**A non-reporting read is not an opt-in tag mode.** `GetPolicy.report = false` is a per-read default,
so routing it through `addDirect` took the sketch's stripe locks on every hit of an ordinary hot key
and bypassed `ReadObserver` entirely: `KeepWarm` never saw evidence of a local read and silently
stopped renewing the key. Such a read is now buffered into the detector leg and drained on the next
tide, while `ReadObserver.onReads` delivers its evidence immediately without allocating a snapshot.
When no reporter is wired, `report` has nothing to exclude and the read takes the normal merged
reservoir. Owner: `AccessCounter.record(String, boolean)`, `ReadObserver.onReads`, `KeepWarm.onReads`.

**No reporter ⇒ detector-only counter.** The tide base becomes the detector's cadence and the
report leg is skipped, so App-only deployments keep buffered counting. The cadence is still not a
fixed batch: the tide pacer compresses a burst toward 50 ms to drain the reservoir, so
`mergeIntoSketches` keeps the accumulator as the sketch-cadence bridge. Owner: `AccessCounter`,
`AccessCounter.mergeIntoSketches`.

**An empty tide is not an ingest.** The reporter's feed loop samples zero-arrival windows, so
`onTide` receives empty snapshots. `mergeIntoSketches` must return before `flushNow` when the
snapshot is empty: advancing `lastDetectorFlushMs` without handing anything to the sketch makes the
first real traffic after an idle period wait out a full detector interval. Only a non-empty residual
is drained at the boundary. Owner: `AccessCounter.mergeIntoSketches`.

**A cancelled detector flush may already be running.** `ScheduledFuture.cancel(false)` cannot
interrupt a task that has started, so a tide's `flushNow()` can cancel an armed flush that is
already waiting for the accumulator monitor, drain the accumulator itself, and later arm a new
task. Without an ownership token the old task then clears the new task's handle and advances the
cadence anchor from an empty accumulator — the replacement becomes uncancellable and the next real
batch waits a full interval. Every arm and every cancellation advances `detectorFlushGen`; the
scheduled task captures its generation and returns immediately if the field has moved on. Owner:
`AccessCounter.flushDetector`, `scheduleDetectorFlush`, `cancelPendingDetectorFlush`.

**The sketch ingest is additive, so a due tide merges before it flushes.** The flush decision runs
before any merge: a snapshot that alone reaches the key cap is handed to the sketch separately from
the residual, because merging a 100k-key scan would drive the reused map's table capacity. Every
other due tide first merges into the accumulator and then flushes one combined batch — the two
views overlap almost completely on a stable hot set, so ingesting them separately paid the sketch's
hash and update twice for the same keys every cadence. An empty accumulator ingests the snapshot
directly, so the merge copy is skipped when there is nothing to combine. The accumulator is sized
for its entry target at the default load factor, and a flush releases its table only above a burst
watermark instead of at the initial capacity: steady-state cardinality must not rehash every
cadence, while one scan burst still cannot pin the peak capacity for the process lifetime.
Shutdown drains the residual accumulator instead of dropping it (the counter's own one-tide loss
contract covers only the reservoir).

Owner: `AccessCounter`, `HotKeyDetector`, `KeyReporter`.

## Sketch

**Every sketch row needs an independent hash.** The key is hashed into 64 bits by
`Hashes.mix64(String)` (FNV-1a over the characters, then a 64-bit avalanche); row zero indexes with
that hash's low half, and each later row re-avalanches it with `mix64(hash64 + row * 0x9e3779b97f4a7c15)`. XORing the value with a row
constant is fully correlated: XOR and the power-of-two mask commute, so two keys colliding in row
zero collided in every row, and the depth-`d` collision bound collapsed to a single row. The same
correlation survived the FastRange path whenever the two hashes shared their high bits. Owner:
`HeavyKeeper.bucketIndex`.

**The sketch hashes the key, not `String.hashCode()`.** The old 32-bit derivation fed
`mix32(key.hashCode())` to both the bucket index and the slot fingerprint. `String.hashCode` is
`31 * h + c` over 16-bit chars, so keys with the same characters in a different order collide
exactly, and a whole word written in a script that occupies the low byte lands in one bucket; sharing
that value between index and fingerprint meant the rows could not separate them either. 1,024 keys
built from one alphabet filled a single bucket column and one fingerprint, so they all incremented
the same slot: the sketch reported one enormous hot key and every other key as cold. The 64-bit hash
replaced it; the fingerprint is now its high half, so a fingerprint match can only mean the hash
actually collided. Owner: `HeavyKeeper.addOne`, `fingerprint`.

**The sketch may approximate counts; it must not invent traffic.** An owned estimate: a row
contributes to a key's estimate only while the slot's fingerprint matches that key. A colliding
fingerprint contributes **zero** unless the slot changes hands (the displacement lottery) — the
occupant's decayed count is never handed to the newcomer. Before this rule a cold key sharing a slot
inherited someone else's traffic and could enter the TopK on it.

**A batch size is not a takeover licence.** A colliding batch used to take the slot whenever
`delta > cur`, bypassing the `decay^count` draw entirely; any batch larger than a moderately hot
occupant therefore displaced it, and the newcomer restarted at its full `delta`. That made the slot
count meaningless: `cur = 50` against `delta = 55` changed hands 100% of the time and the new owner
kept all 55 units it never paid for. Takeover now requires the same lottery every other collision
pays, and the slot restarts at the batch's remainder above the displaced count —
`max(1, delta - cur)`. Owner: `HeavyKeeper.addToSketch`, `decayCollisionSlot`, `takeoverSlot`.

**A slot payload publishes after its fingerprint detaches.** `probeSketch` is deliberately
lock-free while every writer holds the slot's stripe lock, so it can read a slot mid-update. Both
handover paths therefore park the fingerprint on the reserved `0` switching sentinel before they
move the sum, publish the sum with release ordering, and publish the fingerprint last; the probe
reads the fingerprint, the sum, then the fingerprint again and discards the sample when the owner
changed. Without the detach a probe could match the old fingerprint and then read the incoming
key's sum, so a member whose traffic had rolled out of the window "borrowed" the new owner's count
and kept its seat through the decay cycle. `fingerprint()` maps a zero hash to `1`, reserving `0`
as the sentinel. Owner: `HeavyKeeper.probeSketch`, `updateEmptySlot`, `takeoverSlot`,
`applyIncrement`, `decayCollisionSlot`, `rotateSketchWindows`.

**The sketch is the single source of truth for membership counts.** A member's count is
re-synchronised from its sketch slot on every decay cycle (`probeSketch(node.fp)`), not halved
independently. Slot sums are a true sliding window, so a key whose traffic stopped reaches zero
exactly when the ring rotates past it; halving instead took `log2(peak / floor)` cycles — a burst
of 1e6 stayed above the `minCount` floor for 17 cycles after its traffic had already left the
window, keeping `minMemberCount` inflated and locking genuinely hot newcomers out. The read is
**lock-free on purpose**: `decayMembership` holds `admissionLock`, and taking a stripe lock there
would invert the class's stripe → admission order. When every row has been taken over
(`probeSketch` returns `-1`) the member halves instead of dropping — a collision can blind the
sketch to a key that is still busy, and that must cost one cycle, not the seat.

**Seats are released when they cannot come back.** A member whose count falls below `minCount`
loses its seat (floor 1, so `minCount=0` still expels): below the admission threshold it can
never re-enter, and keeping the seat starves a better candidate and depresses the O(1)
fast-reject floor.

**Collision decay is exponential in the occupant's count.** Each incoming unit removes one occupant
unit with probability `decay^cur`, sampled as `Binomial(delta, decay^cur)` and capped at
`min(delta, cur)`. A hot slot therefore resists cold churn: at the default `decay=0.92` a
one-unit collision against a 1,000-count slot has probability `0.92^1000`, effectively zero, while
a small count still turns over quickly. Before this rule the collision sampled
`Binomial(cur, decay)` per collision — a constant per-unit survival probability independent of the
occupant's count. One `delta=1` cold key hitting a 10,000-count slot removed about 8% of the count;
under a high-cardinality cold scan the count collapsed geometrically and the real hot key was
evicted from the TopK. The exponential form is the HeavyKeeper protection the sketch exists to
provide. Owner: `HeavyKeeper.decayCollisionSlot`, `collisionDecays`, `decayProbability`.

**Collision decay distributes its decrement with a carried remainder.** Each window's share is
`floor((wv * decays + carry) / cur)` and the modulo becomes the next window's carry, so the shares
sum to exactly `decays`. Independent per-window flooring subtracted nothing at all whenever
`decays` was smaller than the number of non-empty windows — with `decays=1` spread over three
windows every share floored to zero, and the collision decayed nothing.

**Fading locks the compound slot update, not the individual counter.** A slot's fingerprint,
running sum and window ring are read and written together; individual `int` writes are atomic but
a combination from two instants is not a consistent slot. Per-stripe `synchronized` guards the
compound update and beat `ReentrantLock`/`StampedLock` on this critical section. Fading runs
every 20 s; admission takes the stripes before the admission lock, and the order never reverses.

**A stripe owns a contiguous block of slots.** The monitor of slot `i` is
`lockStripes[i >>> stripeShift]`, with the shift derived from the geometry so a block covers ~16
slots and the monitor count is clamped to 64…2048. Interleaving by `i & lockMask` put _adjacent_
slots under different monitors, and one 64-byte line holds two or three 24–40-byte slots: two
threads updating neighbours ping-ponged that line between cores while sharing no data at all, and
`fading` swept the table strided by the monitor count — 2048 passes at a ~80 KB jump, touching
every page 2048 times and defeating the prefetcher. With contiguous blocks a monitor's slots cover
whole lines, so a boundary line is the only one two monitors can share, and the sweep is one
ascending pass over `table`. The shift is one integer op on the hot path, and hash uniformity is
unchanged because `bucketIndex` already spreads the fingerprints. Owner: `HeavyKeeper.lockStripes`,
`stripeShift`, `addToSketch`, `rotateSketchWindows`.

**Membership counts use max-merge with a deadband.** A hit adds its batch to the sketch before the
raise, so the stored count was behind on every hit and the strict compare-and-raise executed a
locked CAS each time. The write is now skipped until growth reaches `max(16, cur / 32)` — the
stored count only feeds ordering and the eviction floor, both tolerant of a few percent of lag —
while a member near `minMemberCount` still raises eagerly, because there the lag decides its seat.
The `LongAccumulator` experiment remains reverted: `reset()` silently drops concurrent
`accumulate()` calls, and a plain `LongAdder` cannot express max-merge.

**A detached member is tombstoned, not merely removed.** The lock-free raise path resolves its
`Node` before the sketch update, so a concurrent eviction can remove that node in the window. Both
removal sites write the reserved negative `DETACHED` value into the node's count: the admission
eviction with a `getAndSet`, the decay drop with a CAS loop that keeps a concurrent raise instead of
overwriting it. A raise that observes the tombstone returns `false`, and `admit` falls through to
the admission lock, re-admitting the key and firing the admission observer. Without the tombstone a
stale node reported `isHotKey = true` while `contains(key)` was already false, and a decay-time
raise could be silently discarded by the removal. The decay drop CASes and unlinks inside the sweep
itself: every structural write to `members` already runs under `admissionLock`, so wrapping it in a
map `compute` bought nothing but a second hash lookup, a captured lambda and a temporary victim
list. Owner: `HeavyKeeper.raiseCount`, `decayMembership`, `evictMinAndPut`.

**The admission observer runs after the admission lock is released.** `notifyAdmitted` reaches
`KeepWarm.onLocalAdmitted`, which reads the L1 table and schedules a renewal; both take locks this
class does not own (a Caffeine bin, the scheduler queue). Invoking the observer inside
`admissionLock` made every admitting read wait on those resources and inverted the class's stated
lock order. `admit` now records whether the key newly entered and fires the observer after the
`finally` unlock; the TopK state is already authoritative, so an observer that runs a few
instructions later cannot admit a stale member. Owner: `HeavyKeeper.admit`.

**Admission resolves the victim and the runner-up in one O(k) pass, then re-validates the victim
under the admission lock.** `findTwoSmallest` returns the minimum, the count it saw and the
second-smallest count in one walk, because the newcomer can only be compared against the count the
scan observed (member counts are raised concurrently) and the runner-up becomes the new
`minMemberCount`. A second walk would pay two full O(k) scans under `admissionLock` per admitted
key. If a lock-free raise lifted the minimum between the scan and the eviction, `isStaleMinimum`
re-resolves the pair instead of evicting a key that is no longer the coldest; without that re-check
a hot member could be evicted while the running minimum stayed wrong for the rest of the cycle.
Every departure, write-path eviction and decay drop alike, goes through
`offerExpelled` — from `evictMinAndPut` or the inline drop in `decayMembership` — so
`AddResult.expelledKey()` and the expelled queue never miss a seat loss. Owner:
`HeavyKeeper.admitOrEvict`, `findTwoSmallest`, `isStaleMinimum`, `evictMinAndPut`,
`decayMembership`.

**The floor is the scanned count, never the victim's live field.** `findMinMember` returned the
victim `Node` and then read `min.count` again; a lock-free `raiseCount` between the scan and that
read turned a floor of 15 into 10 000, and the fast-reject path refused every newcomer between the
two real counts until the next decay sweep — up to a full decay interval in which a genuinely hot key
was treated as cold. The scan's own `minCount()` is the only value the floor may be derived from. The
same sweep used to lower a member's count without re-probing: a concurrent `addOne` that updated the
sketch but skipped its member CAS (because the estimate did not beat the old count) was swallowed by
`CAS(1000 -> 0)`, and `fading()` then expelled a key the sketch had just called hot. A lowering CAS
now re-probes and lifts the member with no deadband. Owner: `HeavyKeeper.scannedMinCount`,
`HeavyKeeper.synchronizeMemberCount`, `HeavyKeeper.raiseCountWithoutDeadband`.

**The promotion floor is a fast reject, zero while the set is not full.** `minMemberCount` is a
volatile lower bound of the coldest seat, so a candidate at or below it cannot win a seat and is
refused without taking `admissionLock`; the authoritative re-check still runs under the lock. While
`members.size() < k` the floor is kept at `0`, because every fresh candidate is admissible and a
non-zero floor would leave the Top-K permanently unfilled. Ties are refused (`<=`, not `<`): a
candidate equal to the coldest member would evict it only to be evicted by the next equal burst,
a churn no ranking benefit pays for. `ADMITTED_SILENT` lets a batch ingest skip the per-key
`AddResult` allocation without losing the admission notification. Owner: `HeavyKeeper.admit`,
`admitOrEvict`, `decayMembership`, `ingestBatch`.

**A ranking snapshot is taken before sorting.** Each member's count is read once into its `Item`
before the sort. Member counts are mutated concurrently (the lock-free max-raise in `admit`, the CAS
re-synchronisation in `decayMembership`), and a comparator that re-read a mutable counter mid-sort
could feed TimSort an inconsistent total order and abort with `Comparison method violates its
general contract!` once membership exceeds TimSort's `MIN_MERGE` of 32. Sorting the immutable
snapshot is total-order-consistent by construction. A node already carrying the `DETACHED` tombstone
is skipped rather than clamped to zero: it left the Top-K inside the window this weakly consistent
walk is traversing, and clamping published it as `Item(key, 0)` — a zero-count ghost in `list()` and
`listTopN()` for a key no longer in the ranking. The truncation clears the tail of the sorted list
in place instead of copying a sub-range. Owner: `HeavyKeeper.snapshotItemsSorted`.

**Slot state is one flat `int[]`**, `[fingerprint, slotSum, w0 .. wN]` per slot. The three values
were separate arrays, so every probe of every row reached three unrelated addresses; at
`width=50_000 × depth=5` each of those is a cache miss, paid per row per add. One slot now sits in
a handful of adjacent ints.

**`WaveCounter` is a counter, not a policy layer.** Its heat-aware routing, tide pacing and
promotion-floor governance are deliberately complex. The full protocol — hot/cold routing, the
exact-versus-approximate precision split, the promotion boundary and governor, the tide pacer, the
memory recycling — is in [Counting engine (WaveCounter)](#counting-engine-wavecounter). The boundary
is the design: count a key, receive batched snapshots. Nothing outside depends on its routing, its
tide state or its promotion policy, and that must stay true.

**One item shape, one count slot, one window index.** `Item` is the single `(key, count)` value
for the membership snapshot, the expelled queue and the public ranking; a private snapshot record
per copy would only add a mapping step. A member's count is a volatile `int` mutated through a
`VarHandle` CAS, not an `AtomicInteger`: the atomic object is a second heap allocation per member
for a value that is already `int`-capped. `activeWindow` is an `int` that `fading()` advances and
every updater reads, so the hot path pays no `AtomicLong` dereference and no `& windowMask`; the
ring index is always already masked. Admission resolves the minimum as a `Node` reference under
`admissionLock`; every removal runs under the same lock, so the reference cannot detach between the
scan and the eviction CAS. A rejected admission returns the shared `AddResult.cold()` — the
per-key record would carry a key no caller may use.

**Admission detaches the victim with a CAS on the count it scanned.** `findTwoSmallest` runs under
`admissionLock`, but a member's count is still raised lock-free (that is what keeps hot hits off the
lock). A `getAndSet(DETACHED)` therefore evicted whichever node the scan happened to name, even one
raised above the newcomer since: the hotter key lost its seat and the colder one took it. The victim
is now tombstoned with `compareAndExchange(min, scannedCount, DETACHED)`; a failed exchange means the
set moved, so the newcomer is re-judged (at most twice) instead of displacing a node it can no longer
outrank. `snapshotItemsSorted` filters on the admission floor rather than "not detached", so a member
whose sketch rows were all taken over — count already sinking, sweep not yet run — is not published
as hot. Owner: `HeavyKeeper.admitOrEvict`, `tryEvictMinAndPut`, `snapshotItemsSorted`.

**The raise deadband never leaves a member under the eviction floor.** A raise smaller than
`max(16, cur / 32)` is skipped only when the count it would write already stands at or above
`expelBelowCount`. The sweep drops anything below the floor, so a skipped write there decides a
membership that no later code revisits. The failure this closes: a member holding 60 against a floor
of 100 was raised to 70 by a hit that returned `isHotKey = true`, the write was skipped as
"interior", and the same window's sweep then expelled the key — the caller was told the key is hot
while `contains` said it was gone. Owner: `HeavyKeeper.raiseCount`.

**Measured layout (`HeavyKeeper.Node`).** Windows 11 (`10.0.29728`, `AMD64`), JDK `21.0.11+9-LTS-211` (HotSpot 64-bit, mixed mode, sharing; default VM flags aside from explicit oops mode), JOL 0.17 `ObjectLayoutAudit` over `benchmark/target/benchmarks.jar`:

| Mode                               | Instance Size (B) | Header (B) | Internal Gaps (B) | External Gap (B) | Key Offsets / Padding                  |
| ---------------------------------- | ----------------: | ---------: | ----------------: | ---------------: | -------------------------------------- |
| `-XX:+UseCompressedOops` (ref 4 B) |                32 |         12 |                 0 |     4 (`28..32`) | `count@12(4), hash64@16(8), key@24(4)` |
| `-XX:-UseCompressedOops` (ref 8 B) |                32 |         12 |                 0 |                0 | `count@12(4), hash64@16(8), key@24(8)` |

`HeavyKeeper.Node` stays 32 B in both modes with zero internal gaps: the 4 B `count` fills the header hole in both, and uncompressed oops absorbs the 4 B trailing alignment gap at `28..32` into the 8 B `key` reference.

## Counting engine (WaveCounter)

The App-side routing counter: how a count reaches the shared table, what the precision budget is per
path, and why the promotion boundary is the exact k-th largest rather than a threshold.

### The problem it solves

N writer threads increment per-key counters at high frequency; a periodic snapshot of distinct-key
counts must reach a downstream consumer. The workload is skewed — a few keys carry most of the
traffic — and the key universe is largely stable across cycles. The design budgets four resources:
aggregate throughput (multi-million ops/s at 16 threads), memory (bounded and flat under churn),
delivery latency (bounded), and a _documented_ precision model.

A single shared table would serialize every writer on the hot keys; per-writer buffering for every
key would multiply memory and delivery work. The answer is to partition the budget by heat.

### Heat-aware routing

Each count goes into one of two paths, both backed by the same `ConcurrentHashMap`:

**Hot path — writer-local, zero shared access.** Each writer merges hot keys into its own private
open-addressing map, and each tide bulk-merges the accumulated residuals into the shared table. The
map claims at most `opMaxCount` **distinct keys** (the bound counts claimed slots, not increments)
and is then sticky: a key the map has no slot for bypasses to the shared table once, on that add
only. It used to clear the whole map on the write thread at `opMaxCount` — `opMaxCount` shared-table
merges plus a full local wipe inside one counted op — which set the tail-latency spike and, worse,
zeroed the head of the hot set so the next adds rebuilt every slot. The set is reclaimed instead by
the deliverer, which counts the claimed slots whose key decayed out of the beacon and the ones that
earned nothing this window, and raises `resetRequested` when either band crosses; the owner honours
it on its next slow-path add, where the merge cost is amortized and off the counted op.

Per-op cost on this path:

- a pointer-equal **2-slot MRU** (last key + previous key) short-circuit, consulted _before_ the
  routing beacon, so a repeated-key op — the common hot pattern, including a 2-key ping-pong and a
  freshly built `String` for the same logical key — never pays the beacon read. The test is
  reference equality (`key == lastKey` / `key == prevKey`), not `String.equals`: a content-equal but
  distinct instance takes the full probe, which is exactly the string walk the shortcut exists to
  avoid. A one-slot cache missed every ping-pong and every new-instance key, so each op paid two
  beacon loads plus the rehash and a cross-core invalidation of the beacon line the deliverer
  sweeps; the second slot removes that class of misses at +8 bytes per writer map;
- a writer-local **direct probe** on the key's own probe chain before the beacon: up to four plain
  `tags[i]` loads walk the slot the key hashes to plus the run a colliding claim left behind, so a
  workload that cycles a wider hot set than the MRU still skips the shared array. The single-slot
  version only caught a key sitting at its start slot; at a 0.5 load factor roughly a quarter of the
  occupied hot keys had been pushed one to three slots along by collisions and fell through to the
  beacon, which the deliverer re-sweeps every decay period — two cross-core loads, a rehash and a
  restart of the local probe per add, on keys already in this writer's L1. An empty tag ends the
  chain, so a cold key still costs one compare;
- the full path refreshes the cache after a successful existing-slot add as well as after a claim; a
  drain never clears a slot or its key, so the cache can only go stale through a bulk capacity
  reset, which clears it;
- on a probe hit, one plain load of the slot's count and **one** opaque store (the single-writer
  protocol below) — no lock, no CAS, no atomic read-modify-write and no release fence: the slot was
  published when it was claimed, and the drain compares the count against its own baseline instead
  of watching a sequence;

The per-map `ReentrantLock` is paid only while the writer reclaims its own map after the deliverer
asked for it, and the deliverer probes it with `tryLock` — a busy writer skips its turn rather than
blocking the tide.

**Cold path — direct lock-free increment.** The cheapest possible write, at the cost of a
documented approximate snapshot window (see [Correctness model](#correctness-model)).

Promotion from cold to hot is a per-cycle decision: every delivery scans the snapshot and promotes
the keys that earn the top `hotLimit` slots, selected from that cycle's counts and floored at
`PROMOTION_FLOOR`. From the next cycle on, the key takes the exact hot path. Membership is
time-sampled: the counting beacon decays on every other promoted tide, so a key that keeps earning
the boundary stays hot while a drifted-away key leaves within four non-empty tides. **Promotion
gates performance only, never correctness.**

### Precision budget

Exactness is expensive in proportion to the time a writer holds a shared structure. The budget is
partitioned by heat: the hot path pays for exactness (in-flight merges are waited out), the cold
path pays for throughput (a bounded approximate window of ~1e-5/op). Sustained hot keys are
promoted and then take the exact path, so the approximation applies only to traffic that does not
justify exactness.

### Parameters are measured decisions, not operator knobs

**Construction is the validation boundary.** `batchConsumer` is non-null, `opMaxCount` and
`hotLimit` are range-checked, and `capacityLimit` (the configured cap plus its 10% headroom, or
`Long.MAX_VALUE` when unbounded) is final so a published counter cannot expose a half-set cap to a
writer.

**`opMaxCount = 256`**, half of `LOCAL_CAPACITY` (512) — the local claim bound. It has to hold the
writer's working hot set, not just amortize a merge: past the bound every add of a hot key that has
no slot bypasses to the shared table, so a bound far below the set turns the hot path into a
per-add shared add (at 128 a 1,024-key hot set bypassed on ~87% of its adds). The price is memory:
512 keys, counts, tags, drained baselines and the bitmap are ~12 KB per active writer — 0.8-3 MB
across a 64-256 thread pool, ~50 MB at the `MAX_HOT_WRITERS` ceiling; a virtual-thread writer owns
no map at all, because a per-request thread never reaches the batch that amortizes one, so that
ceiling is a platform-thread bound. A heap-constrained deployment
can pin it back to 128/256: the sticky-full bypass, the sequence-free add and the reclaim all work
at that size, they just bypass more.

**The promotion boundary is the exact k-th largest count, not a threshold.** The top `hotLimit`
keys of the cycle earn the hot slots. A log2-bucket histogram of the snapshot locates the boundary
bucket (one O(n) pass with a leading-zeros log per key); the boundary value is selected inside that
bucket by quickselect, never a power-of-two edge. This is scale-free by construction: a relative
hot spot qualifies at any traffic volume, which a fixed absolute threshold cannot do (a low-volume
cycle's top key measured 0 promotions at 80 counts). `PROMOTION_FLOOR` (10) keeps noise keys
(1–9 counts/cycle) out of the hot set. A snapshot below `MIN_PROMOTION_KEYS` (16) distinct keys
skips promotion only while it is also thin: the scan gate is lifted once the window carries at least
`MIN_PROMOTION_KEYS x floor` adds. The gate is a wasted-work guard on a sample too small to mean
anything, but keying it on cardinality alone skipped the canonical hot set — a handful of keys at
high volume — so the beacon stayed empty, every add of those keys routed through the shared table
and the writer-local map was never used at all.

When the exact k-th largest cuts a tie-band wider than the remaining slots, promotion is
incumbent-first: renewing members are re-promoted before any newcomer. The pre-decay beacon state —
the only last-tide membership memory — is captured in `splitIdx` before the halving decay zeroes
it, so the capacity break never evicts a renewing key and the hot set stays stable under flat
distributions where every promotion would otherwise be a coin flip. One array carries both sides:
incumbents fill from index 0 upward, newcomers from the top downward, and the two fronts cannot
cross because every qualifying key lands on exactly one side. Selection and split are
routing-only and cost zero per op; the deliverer pays the bucket pass, the quickselect and the
tie/blocked pass on scan tides (O(bucket) expected) plus the incumbent split on overflowing tides.
A stable-workload shortcut reuses the previous tide's exact boundary as a sweep filter, so
selection runs over the ~`hotLimit`-key list instead of the bucket whenever that list provably
holds the k-th largest. The filter is kept in the governor's `REF_WINDOW_MS` domain and scaled into
whichever window the tide measured: a raw per-window count is priced against the previous cadence,
so after the pacer drops 500 ms to 50 ms the remembered cutoff is ten times this window's counts,
the collected list is empty and the shortcut silently never fires — exactly when the shorter window
made the bucketed path most expensive. Two further gates bound its cost: a previous boundary of 1 is
not collected at all (it would admit nearly the whole snapshot), and a list materially larger than
the view the bucket path would scan is declined — a stale low boundary must not turn a
few-hundred-key selection into an O(snapshot) one.

**The boundary is an exact selected count, not a quantized bucket edge.** A 64-sub-bucket
quantization of the bucket systematically **underestimated** the true cutoff (`kth >= 2^b`), and on
non-overflowing tides the refinement was skipped, so the governor's "floor above boundary" stale
evidence, the flood signature, the admit condition and the veto band were all computed against a
lower boundary than the honest cutoff. The result was over-probing healthy states, inflated excess,
over-filtering, flicker and admit latency. The exact selection costs a deliverer-side three-way
quickselect over a compact value buffer (`selectValues`), never over an indirect index view: the
scan is sequential, the packed (value, hash) pairing survives, and the three-way post-condition
yields the qualifying count directly (`n - lt`), so the second pass over the view is gone. A
counter-seeded pseudo-random median of three blunts adversarial orderings that defeat a fixed middle
pivot; equal-value bands (flat workloads) collapse in one pass instead of degrading to O(n²). The
generator state lives on the deliverer, not in the input size: a seed derived only from `n` is
reproducible, and a key distribution can then be built to hit the partition's quadratic case on
every tide.
Owner: `WaveCounter.estimateBoundary`, `selectBoundary`, `selectKthPartition`, `selectValues`,
`aboveKthIdx`.

The histogram is 63 buckets because a positive `long` has at most 63 significant bits:
`63 - numberOfLeadingZeros(v)` lands in `[0, 62]`, so every bucket is reachable and `1L << bucket`
stays positive — the old 64th bucket was unreachable and its clamp branches were dead. Bucket 0 is
exactly the count 1, so its cutoff and qualifying count are known without a scan.

**`hotLimit = 1024`** caps the active promoted set so pathological traffic cannot grow it without
bound. The non-overflow scan enforces the same cap against the slots that survived the decay: its
selection bound is only the current tide's qualifying count, so 900 surviving incumbents plus a
1024-key burst used to activate every newcomer and read ~1924 active rooms. When `remain` reaches
`hotLimit`, only an existing beacon member may renew; a newcomer is skipped without entering the
renewal numerator. The routing beacon is the compact 2+2 role-evidence array of `hotLimit × 32` rooms (≈16 KB
at 1024 — no key strings retained, so cold keys stay GC-eligible), with a ~0.37% false-positive
rate at full capacity. A false positive only routes a cold key onto the bounded hot path, whose
counts converge in the same table. The beacon is read on every count, so its footprint stays small: `1024 × 32` rooms is ≈16 KB (L1/L2 cache sized), and keys beyond `hotLimit` fall back to the cold path (no sweep table is archived here; see [README.md benchmark block](../../README.md#performance-benchmarks) for current hot-path throughput).

**The promotion floor is a renew-disambiguated governor (`MoonsTidalForce`).** The absolute floor
(10) is only a seed: the floor never filters above the histogram boundary. Every governor number is
expressed per `REF_WINDOW_MS` (500 ms) and converted at the scan boundary — the floor scaled into
the tide's actual window, the selected boundary scaled back — because the governor also owns the
cadence: at the 50 ms burst interval an unconverted floor of 50 is a 1,000/s gate, ten times the
100/s gate it was learned as, and it blocked the very hot keys the shorter window was measuring.
Distress — where occupied
hot slots earn less per slot than cold keys earn per key (the density-ratio evidence), or a
saturated set that must shed its marginal slot — arms a bounded raise-walk that filters the stale
tail. An empty hot set collapses the floor to the seed. A healthy tide never admits blocked keys
instantly: an instantaneous admit-to-boundary is indistinguishable from a noise burst, and it
fought the raise decision — a confirmed raise landing over-filtering was cut straight back to the
boundary, so every probe self-destructed on the tide after it confirmed (0/100 pollution resistance
in the 200-core + 2k-noise adversarial run). The audit clock and the release walk now release an
over-raised floor within a bounded number of tides instead.

**A saturated hot set renews its live members in place.** The saturated branch used to enumerate
the beacon read-only, so a full set's members never refreshed their evidence: every fourth tide
(zero at the first sweep, then the second) read `remain` as zero, renewal as 0.00, and the empty-set
collapse dumped a healthy 1,050-key hot set back to the seed — once per four tides, forever (10
false collapses in 40 steady tides). The branch now re-promotes every live member that still earns
the threshold: its rooms are already active, so the renewal consumes no slot, evidence stays at
2-3, and deadbeat members still decay out on the normal schedule. Owner:
`WaveCounter.computeReading`.

**The renewal ratio counts incumbents, not promotions.** The numerator is the slots that were
already members BEFORE the scan (pre-decay evidence, or the split's incumbent side), and the
denominator is `preDecayRemain` — the set the tide inherited, which is exactly the set it was asked
to renew. The old `memberKeys / remain` counted newcomers as renewals, so a saturated set whose
stale 824 slots were refilled by 824 fresh noise keys read 1.00 instead of 0.20, and the governor
never saw the churn. Bounding the denominator by the post-scan size revived the same blindness in
the other direction: a set that shrank left its departed members out of the divisor, so a
1,024-slot set down to 300 live slots with all 300 renewing read as perfect health instead of the
0.29 that should have armed an audit. The pre-decay count is captured in the same SWAR sweep that
decays the beacon (`preDecayRemain`), so the denominator costs no second pass; a cold start
(`preDecayRemain == 0`) falls back to the promoted share, which reads 1.0 on the tide that fills an
empty set. Owner: `WaveCounter.decayCounts`, `computeReading`.

The raise is an evidence-based, reversible probe (goal verdict, budgeted undo, retry backoff): an
unconditional step would ratchet the floor past the whole distribution on rotating hot sets and
oscillate forever under key churn. Veto-return, audit clock and saturation release are defensive
machinery; the histogram boundary stays scale-free. Two volume-gated regime switches extend it: a
quiet regime (rate < `QUIET_RATE_PER_SEC`, empty set) drops the floor to `QUIET_FLOOR` so any key
routes hot, and a raised floor blocking the whole incoming distribution at high volume collapses in
one tide (the flood collapse) instead of the wrong-direction raise-walk plus a slow decay-driven
collapse. Entering and leaving the quiet bypass are both complete regime switches
(`endWalk`, `state.reset`, `positions.reset`, `rates.reset`; the entry then sets `QUIET_FLOOR`):
the walk/retreat state and the anchors were measured against the other volume regime, and a
one-sided reset strands them. Restoring only the floor on re-engage leaves an in-flight walk armed
against the quiet floor's base: its crash undo drags the floor back to `QUIET_FLOOR` — below
`PROMOTION_FLOOR` — and its `retreatTarget` points at a sub-seed position, so the governor spends
tides climbing out of a floor it must never hold. The volume EWMA is folded once per non-empty
tide by the deliverer in counts per second (`snapshotSum * 1000 / windowMs`), not in raw per-window
counts: the cadence is adaptive and externally adjustable, so dividing a window-count EWMA by the
current window mixed units (a 500 ms sample under a 50 ms interval over-ranked the rate ~5.5x, and
a stable 50 ms interval under a 1000/s stream read as quiet). Both switches are wall-clock-debounced. Two refinements bound the probe
machine's worst cases: a confirmed raise shields the re-arm for `CONFIRM_SHIELD` tides (no
alternating-workload ratchet), and the walk budget binds on both verdict branches.

**A release walk prices its stride from the smoothed renewal against its own FROZEN crash bar.** The
arm freezes the base renewal, the smoothed renewal and the noise margin; the crash bar is
`baseSmoothed - margin` and never moves for the life of the walk. The stride is
`clamp(round(STEP_INITIAL * (smoothed - bar) / margin), 1, STRIDE_MAX)`; at the arm it is the
initial probe step, approaching the bar it shrinks to 1, below the bar it creeps while crash
persistence accumulates. Recomputing the margin every tide (the previous shape) let noise re-entry
inflate the deviation and LOWER the bar the verdict judges — the noisy tide then postponed its own
crash. The confirm reads the RAW renewal against the frozen baseline within half the minimum
evidence: with the smoothed signal the test is satisfied by the arm value for the first tides, so a
release that stayed below its baseline still confirmed and the FAILED rung never priced the
direction. Owner: `MoonsTidalForce.releaseStride`, `releaseEnding`, `Walk`.

**A veto return is geometric, covered and re-tested.** The veto holds for `PROBE_STREAK` tides and
samples renewal; recovery re-plants the anchor at the held position, persistent shortfall deepens
the target. The descent halves the remaining distance every stride
(`(stride + 1) >>> 1`), so any target in `[10, 256]` lands in at most eight steps and the old
`192 -> 10` cliff — a fixed 8-count cap with a budget that expired one stride short — is
structurally gone. A recovering stride resets the worsening streak, and the landing enters a
two-tide anchor re-test: an anchor whose position cannot earn its reference is discarded instead of
being trusted for the next veto. A raise arm also waits for a second consecutive distress tide and
then takes its first step in the same tide, crossing a boundary above the floor directly to
`boundary` instead of crawling the dead zone in 8-count strides. It stops AT the cutoff rather than
past it: the keys tied at the cutoff are exactly the members the top-k already selected, so
`boundary + 1` excluded the whole tie band, emptied the candidate set for one tide (renewal 0) and
tripped the flood signature on the governor's own raise — a self-inflicted collapse that reset the
floor to the seed and doubled the ladder rung about every eight tides, with the candidate set at
zero for the tide that paid it. Owner:
`MoonsTidalForce.retreat`, `stepRaiseFloor`, `shouldArmRaiseWalk`.

**A regime collapse resets the governor in one tide but preserves priced ladder state.** An empty
hot set above the seed, or a raised floor blocking the whole high-volume distribution (the P2 flood
signature), proves the floor is stale. Resetting immediately avoids the wrong-direction raise walk
(parked by the renewal == 0 gate) plus the slow four-tide decay and the empty-set collapse.
In-flight walks and retreats are cancelled so their budgeted undo cannot drag the floor back;
distress/veto history, the audit clock, the anchor and the renewal/volume references belong to the
old regime and are reset. A walk killed by the collapse is priced FAILED before the wipe, and any
already-priced ladder state survives, so the backoff throttle keeps an oscillation loop bounded;
`floodLock` deliberately survives, because clearing it would re-arm into the same flood. Owner:
`MoonsTidalForce.collapse`, `emptyCollapse`, `floodCollapse`.

**`deliverIntervalMs` (500 ms standalone default; `zeta.report.interval` when the reporter wires the
counter), adaptive.** Delivery latency is bounded by one adaptive interval: a
tide that delivered ≥ 20,000 distinct keys re-schedules at 50 ms, scaling linearly back to the base
as the backlog shrinks — trading burst-detection latency against delivery overhead, self-damping as
the reservoir drains. The ramp is driven by `TidePacer`: the raw backlog is folded into a smoothed
reference with fast-attack (bursts shorten the cycle immediately) / slow-release (the fast cadence
drains over ~5 tides instead of snapping back) asymmetry and a still band (in-band jitter moves
nothing). Consecutive empty tides stretch the cadence up to 2× the base — the empty-tide ladder, so
idle cycles stop paying quiescence, decay and wakeups at the base rate — reset by any non-empty
tide. (The former `ReportFeedLoop` cadence tuner was removed; see [Ruled out](ruled-out.md).)

**`SNAPSHOT_QUIESCENCE = 1 ms`** is the price of the cold approximate window. It is paid when the
shared table received any write this cycle: the cold-write flag in `Reservoir.state` is set by every
insert path — cold first-inserts and every merge (read-gated, so only the first mark of a cycle pays)
— and captured and cleared with the swap. Entries inserted by any path (including hot-path drains) are visible to
cold hit-writers, whose adds need the same window, so only a cycle with no shared-table writes
skips it — and its old table is empty anyway. The wait parks instead of spinning, so the cost is a
yielded core for most of the window, not CPU burn.

### Buffering boundary

**`WaveCounter` is a counter with a delivery contract, not a policy layer.** It routes keys by
heat into two paths: hot keys merge into a per-writer local map (no shared contention, sticky-full
at `opMaxCount = 256` distinct keys per writer and drained into the shared table on the tide) and
cold keys write directly to a lock-free shared table. One snapshot is delivered per tide; the tide
pacer shortens the cycle under bursts
and stretches it when idle.

**The boundary is the design, and it must not leak.** Callers count a key and receive batched
snapshots. Nothing outside depends on the routing decision, the tide state, the promotion floor,
or the promotion-boundary selection. Its internals — heat-aware routing, the promotion-floor
governor, quickselect boundary selection, the beacon decay — are deliberately complex and are
not a refactoring target. Keep new policy out of it; if a caller needs to know _why_ a key was
promoted, that belongs in `HotKeyDetector`/`AccessCounter`, not in the counter.

Owner: `WaveCounter`, `AccessCounter`, `HotKeyDetector`.

**A counted cell is published with its count, and the reset request is read before the fast path.**
`insertOrAdd` publishes the cell already seeded with the insert's delta (`new ColdAdder(delta)`) and
only then calls `putIfAbsent`, so a tide snapshot never observes the key at zero; `count` checks
`resetRequested` before the MRU probe, not only after
both probes miss. The failure this closes: (a) a snapshot that walked the table between the insert
and the add published `(key, 0)` — a real key reported as silent for one window, and the first add
paid the adder's cell expansion while the snapshot was reading it; (b) a writer whose traffic
narrowed to the two MRU keys never reached the staleness check, so up to a full local table of keys
the router no longer sends it stayed pinned for the life of the thread. Owner:
`WaveCounter.insertOrAdd`, `WaveCounter.coldInsert`, `mergeHotKey`, `count`, `Ceils.resetRequested`.

### Correctness model

**A cold insert and the rotation arbitrate on one word.** `Reservoir` packs the reservation count, the
quiescence flag and the retired bit into `state`, and a cold insert marks the flag with a
compare-free RMW that also reports retirement: `markColdWriteIfActive`. Before this the flag was its
own boolean and the path was read-table, mark, insert — a rotation could retire and snapshot between
the read and the mark, see the flag clear, and the insert then landed in a table nobody would read
again, so the count vanished with no error and no counter. The caller now retries against the fresh
reservoir, and a reservation arms the same flag in its CAS, so an in-flight merge can never be
invisible to the rotation. Owner: `WaveCounter.Reservoir`, `coldInsert`.

**A step must move the gate it is priced against.** The governor keeps its position in 500 ms units
and converts it with `round(floor * tideWindow / 500)`. On a short tide several positions collapse onto
the same gate, so a one-count raise left the promotion cutoff exactly where it was: the walk re-tested
the same regime, read "no improvement", and crashed — the floor could not rise at all. Both directions
now lift the new position to the smallest one whose gate differs, in closed form
(`ceil((eff + 0.5) * 500 / window)`), and the raise step no longer treats `boundary == floor` as a
completed step: it falls through to the density/saturation creep instead of rewriting the same
position. Owner: `MoonsTidalForce.stepRaiseFloor`, `computeNextReleaseStep`, `effectiveFloorFor`.

**The hot path is exact without an atomic on the slot.** Each writer owns its slots: the owner is
the only thread that stores a key or a count. A drain scans the occupancy bitmap with acquire,
merges `counts[i] - drained[i]` into the shared table, and advances only its private `drained[]`
baseline; it never clears a slot, never rewrites a key, and never touches the last-key cache.

Two interleavings cover the race. A claim published before the drain's bitmap read is seen with its
whole entry, because the bit is a release store and the read is acquire. A claim published after the
read is missed this round and picked up by the next one, because its count sits above the baseline.
A count stored after the read may still be observed by the scan — then the next round's difference
is zero, since the baseline advanced to the value it observed. Never lost, never double-counted.

The sequence these drains used to watch is gone. It was a per-increment release store, bought to let
a tide skip a map that had not moved since the last drain; on AArch64 that is a `stlr` (a full store
barrier) on every counted op, and on x86-64 the write still dirty a cache line the deliverer had
pulled shared, so every add paid an RFO for a hint the bitmap already answers. The skip test is now
the bitmap itself: eight `long` loads at the shipped capacity.

The previous shape made every increment an atomic read-modify-write (`AtomicLongArray.getAndAdd`)
and every drain a take (`getAndSet(0)`), with a "0 return" recovery for a racing add that landed on
a taken slot. That is exact, but it puts a lock-prefixed instruction on the hottest path (`LOCK
XADD` on x86, `LDADDAL` on AArch64) and forces the writer to re-hash, re-probe and re-claim every
slot after each tide, because the drain clears the map wholesale. The single-writer shape removes
both: the hot path is a plain load plus a release store, and a slot survives a drain, so a
steady-state hot key keeps its slot and its last-key cache across tides.

**A claim's publication order is key → count → tag → bitmap bit.** The bit is the release store and
the drain reads it with acquire, so a visible bit implies a complete entry. The tag is
thread-private — only the owning writer probes it — so it needs no fence of its own; it exists to
make the probe cheap, not to publish. The old tag-first ordering (tag as a cross-thread publication
word) was the fence for a tag-driven recovery sweep that no longer exists: a drain that never clears
a slot has nothing to recover.

**The reservoir reservation is lock-free, and a successful reservation is always waited for.** The
outgoing table's state word holds a 31-bit in-flight count and a sign bit; a merge reserves with a
CAS from a non-negative value, and the rotation replaces the reference first, then sets the sign bit
and waits for the count to reach zero. A CAS that succeeds is ordered before the retire on the same
word, so the rotation's wait necessarily sees it; a reservation that arrives after the retire reads
a negative value, fails, and retries on the fresh table. The previous shape serialized every
discharge capture on one `reservoirGate` monitor and allocated the fresh table inside it — a
high-cardinality burst sized the table at up to 2^20 buckets and blocked every discharging writer on
that allocation; the lock-free protocol pre-allocates the fresh table outside the critical section.
Owner: `WaveCounter.captureAndReserve`, `Reservoir.tryReserve/retire`.

**The pads separate the zones they are between, and only those.** A 128-byte run of padding
guarantees that a field before it and a field after it never share a 64-byte line, no matter where
the object base lands: two offsets more than 64 bytes apart cannot collide. What a pad cannot do is
separate two fields that HotSpot places on the same side of the run, and the JVM's layout groups
fields by width across the whole hierarchy — an inheritance boundary is not a cache-line boundary,
so a 4-byte `int` lands in the header gap and every reference is packed together after it. Measured with JOL 0.17 `ObjectLayoutAudit` (see [Cache-line layout of the two hot classes](#cache-line-layout-of-the-two-hot-classes) for setup): in `Ceils`, `CeilsWriterFields` (`writer=136..176` compressed, `136..200` uncompressed) and the deliverer's `resetRequested`/`drained[]`/`lock` (`deliverer=304..316` compressed, `328..352` uncompressed) sit on opposite sides of one 128 B pad (`pad1=176..304` compressed, `200..328` uncompressed), which is the split the drain protocol needs. A second 128-byte block added
nothing to that gap and cost 128 bytes on every writer's `ThreadLocal` value, so the chain is
`CeilsPad0 → CeilsWriterFields → CeilsPad1 → Ceils`. In `WaveCounter` the `beacon` reference (164)
and the `reservoir` reference (172) still share a line, because both are references and the pad
class's longs are placed before them. A five-class
`LeadPad → HotRoFields → HotPad → HotRwFields → HotPad → WaveCounter` split, proposed to isolate
`reservoir` and `hotLocals` the same way, was measured to leave `reservoir` adjacent to `hotLocals`
and the beacon while adding ~250 bytes per counter — see [Ruled Out](ruled-out.md#counting-engine-and-local-sketch). `@Contended` was ruled out
because it needs `-XX:-RestrictContended` on the user class path. Owner: `WaveCounterHotFields/HotPad`,
`CeilsPad0/1`.

**The cold path is approximate.** A cold writer that captured the table reference just before the
tide swap may write into the old table after the snapshot. The 1 ms quiescence window reduces this
to a preemption of > 1 ms — measured on deliver-racing and slow-consumer stress: typical loss 0,
worst observed ≈2.1e-5/op. The window is skipped only on cycles with no shared-table writes, whose
old table is empty anyway. With the window paid, residual loss requires a preemption > 1 ms; a
miss-path writer preempted across the swap re-targets the new table via its `putIfAbsent` re-read.
Sustained hot keys are promoted and then take the exact path.

### Delivery

A self-rescheduling flusher — a one-shot tide that re-arms itself at a backlog-adaptive delay —
merges every writer's hot local map, swaps the shared table, waits for in-flight merges plus the
gated quiescence window, drains the old table into a flat snapshot and delivers it once per cycle.
The snapshot carries the measured swap-to-swap window, and the consumer receives it before the
promotion pass: O(n) promotion work cannot add to the delivery latency the consumer sees, and the
next delay is computed after delivery, so an apply-mode tuner's new base arms the very next tide.

**The snapshot is a structure of arrays, not a map.** `TideSnapshot` carries the keys, their counts,
the valid length, the window's total and the window itself. The previous shape built a
`HashMap<String, Long>` per tide: at the reporter's 100k-key capacity that is a hash table, one
boxed `Long` per entry and the growth copies — several megabytes of short-lived garbage every
window, on top of a boxing allocation per key. The consumer chain that matters (sketch ingest, warm
scheduler, consistent-hash routing) only walks the entries, so the arrays are handed over in place
and every one of those paths reads them without unboxing; `toMap()` exists for adapters and tests
that genuinely need the boxed form. The volume the governor folds is accumulated during the same
drain and rides in the record, which retired the `lastSnapshotSum` field that existed only to save a
second O(n) pass over the delivered map.

**The snapshot's arrays are read-only and flow through the reporter without copies.** `TideSnapshot`
documents a read-only ownership contract: the counter allocates fresh `keys`/`counts` arrays for each
tide and never reuses or mutates them, so `DefaultKeyReporter` passes them straight into a
single-Worker batch without copying. Its `Admission` holds targets and epochs in parallel primitive
arrays rather than a `HashMap` plus boxed `Long`s, and the single-target flush (`enqueueSingleTarget`)
forwards `TideSnapshot.keys()` and `counts()` unchanged after a validity scan, allocating no
`Shards`, `HashMap`, predicate or bucket. For multiple Workers the sharded path still builds only the
per-shard batches needed. This removes the per-50 ms map/boxing garbage from the App's steady-state
reporting path; `toMap()` remains for adapters and tests. Owner: `TideSnapshot`, `DefaultKeyReporter`,
`DefaultKeyReporter.Admission`.

**An idle tide keeps its reservoir and reuses its task.** `WaveCounter.tideWatcher` returns
`TideSnapshot.empty(windowMs)` when the current reservoir has an empty map, no cold write was seen
and no merge is in flight, leaving the live reservoir in place instead of allocating a fresh
`ConcurrentHashMap` and `Reservoir` on every idle cycle. The scheduled `tideTask` is a cached
`final Runnable` rather than a per-schedule lambda, so an idle App's steady-state tide allocates
nothing. `destroy()` forces one final rotation to drain and quiesce. Owner: `WaveCounter.tideWatcher`,
`WaveCounter.tideTask`.
Dead writers' registry entries are removed, and their residual local counts are merged first; a
writer that dies between that drain and the liveness re-check is drained once more before its map is
recycled, because the final batch may have landed after the drain released the map. The deliverer's
own `tryDrainInto` does not reserve a reservoir slot: the settle-wait runs after that drain in the
same thread, so the two contended atomics per live writer per tide bought no ordering the call graph
did not already provide. A recycled map whose lock is still held (the owner died between the lock
acquisition and the protected block) is discarded instead of blocking the deliverer on a lock that
can never be released.

**The running future is cleared before the tide re-arms, and the body is serialized with destroy.**
The one-shot future that is currently running stays `isDone() == false` until `run()` returns. If a
scheduler fires it early, re-arming without clearing would leave the field pointing at the running
task, so `tide()` clears `pendingTide` under `tideScheduleGate` before its body and re-arms in the
`finally`; `scheduleTide` is its only other writer. A `tideExecutionLock` (outer to the per-map
`Ceils.lock` and the schedule gate) serializes the body against
`destroy()`'s final drain. `destroy()` cancels the pending future, shuts down an owned scheduler,
then takes that lock before its final merge/snapshot/cleanup, so the consumer is never invoked
concurrently and a tide that starts after shutdown returns without delivering. Because the lock is
the only context in which the reservoir reference is replaced, `destroy()` reads the table once for
its whole registry sweep and drains every writer into it — no per-writer capture/reserve, no gate
traffic, no in-flight churn on the teardown path. `scheduleTide` re-checks the shutdown flag inside
`tideScheduleGate`: a reschedule racing destroy could otherwise pass the outer check, wait for the
gate while destroy cancels the pending future, and arm a fresh one after the cancel.
`acquireLocal` re-checks shutdown after registering and removes its registry and ThreadLocal entries
if destroy already cleared them; a late registration would otherwise pin a dead writer thread and
its map.

### Memory

The shared table holds exactly the live key set (no per-batch duplication); each writer's hot local
map is bounded by `opMaxCount`, and the hot set by `hotLimit`. A first insert allocates one
`ColdAdder` — a plain `long` seeded with the insert's delta, which spills into a striped
`LongAdder` only after a failed CAS proves contention. A hit — the dominant case, including the
dozens of writers draining the same hot key after a swap — takes the existing cell with a plain
`table.get` and adds to it.

**Why not a `LongAdder` per first insert.** `LongAdder` has no seeding constructor, so
`new LongAdder(); adder.add(delta)` executes `casBase(0, delta)` — a lock-prefixed CAS on an object
that has not been published yet — for every first insert, i.e. for the 80-90% of cold-tail keys a
Zipfian tide writes exactly once (measured: 20-30 cycles plus the store-buffer drain, on a path that
was doing nothing but publishing an initial value). Seeding the count in the constructor makes that
store plain, and the object is 24 B under compressed oops against `LongAdder`'s 32 B — 8 B per live
key, i.e. 800 KB per 100k-key tide and a matching cut in allocation rate. The spill keeps the
contention behaviour the striped class exists for: the first failed CAS creates the `LongAdder` once,
and every later add routes there, so a hot key still scales.

**Measured layout (`WaveCounter.ColdAdder`).** Windows 11 (`10.0.29728`, `AMD64`), JDK `21.0.11+9-LTS-211` (HotSpot 64-bit, mixed mode, sharing; default VM flags aside from explicit oops mode), JOL 0.17 `ObjectLayoutAudit` over `benchmark/target/benchmarks.jar`:

| Mode                               | Instance Size (B) | Header (B) | Internal Gaps (B) | External Gap (B) | Key Offsets / Padding        |
| ---------------------------------- | ----------------: | ---------: | ----------------: | ---------------: | ---------------------------- |
| `-XX:+UseCompressedOops` (ref 4 B) |                24 |         12 |                 0 |                0 | `overflow@12(4), base@16(8)` |
| `-XX:-UseCompressedOops` (ref 8 B) |                32 |         12 |      4 (`12..16`) |                0 | `base@16(8), overflow@24(8)` |

Compressed oops packs `overflow` flush into the header hole (24 B, zero loss); uncompressed oops widens `overflow` to 8 B, leaving a 4 B internal gap at `12..16` for a 32 B instance.

**The drained table is not recycled.** The previous shape published the previous cycle's table
behind a single `SoftReference` and reused its adders on the next cycle's first inserts. Every reuse
paid a `SoftReference` dereference, a `ConcurrentHashMap.remove` on the old table (a second hash, a
bin lock and an `addCount(-1)`), and a `reset()` of a `Cell[]` that may have inflated under
contention; and the whole previous table — one cycle's key universe — stayed strongly reachable
across the cycle, so it survived into the old generation and was scanned as a soft reference at
every STW. The saving was one ~32-byte adder per first insert. Fresh allocation is cheaper than the
O(new keys) contended removals plus the retained old cycle, and it removes the soft-reference
scan from the GC's critical path.

Per-writer `Ceils` maps follow a separate discipline: dead writers' drained maps are pooled for the
next writer (`ceilPool`, capped at `CEIL_POOL_CAP`), so per-request-thread deployments allocate a
local map at most once per pooled wave instead of once per request. The pool's size slot is reserved
before the offer (`incrementAndGet`, rolled back when over cap), so a concurrent `acquireLocal`
poll cannot drive the counter negative or admit a map past the cap. Memory therefore tracks the
concurrent hot-writing thread count (~9 KB per live thread that ever counted a hot key — the slots,
the occupancy bitmap and the drain baseline), not cumulative churn — a large but live writer pool
retains one map per thread until the thread dies and the tide reaps it.

The distinct-key estimate lives inside the rotated `Reservoir`, so a new cycle starts it at zero
without a reset write on the counter's own line. Below `EXACT_ESTIMATE_LIMIT` (4096) each first
insert credits 1; above it only one insert in `approxSampleStep` (8 or 32, by capacity) credits the
step, so the shared atomic sees 32x fewer RMWs while the expectation stays exact. The previous
`AtomicLong` next to the counter header took one contended `LOCK XADD` per first insert — the
cold-path hot spot under a high-cardinality burst — and the estimate is only consumed by the soft
capacity guard, which already carries a 10% headroom.

**An unbounded cycle keeps no counter at all.** The sampling mask degrades to 0 when no capacity is
configured, and `(hash & 0) == 0` is true for every key — so the shipped shape charged _every_ first
insert a `LOCK XADD` on one shared word (a single-line ownership transfer, ~40-100ns, upper bound
~10-25M inserts/s across cores) whose only readers were a metric and the next rotation's pre-size
hint, neither on the write path. The estimate now falls back to `map.size()` in that mode: only the
bounded mode — whose guard _is_ on the miss path — still pays the sampled atomic, and the
pending-keys metric became exact instead of sampled as a side effect.

**The fresh table is pre-touched.** `new ConcurrentHashMap<>(n)` only sets `sizeCtl`; the `Node[]`
is allocated by the first `put`, inside `initTable`'s `sizeCtl` CAS, and every other writer that
arrives in that window yields in a spin. A 262k-slot table is ~1MB of zero-filled array (a
few hundred microseconds with cold pages), and the rotation published the reservoir _before_ it
existed — so the first writer after every swap paid it while its peers spun. The constructor now
inserts and removes an empty-key sentinel, on the deliverer's thread and before the reference is
published; the empty key is rejected by `count`, so it cannot collide with a counted key, and the
remove leaves the table empty and its size at zero.

The deliverer's reused scan arrays are lifecycle-managed
per tide: the filtered index views (`candidateIdx`, `aboveKthIdx`, `splitIdx`, `splitHashes`) grow on
demand — pre-sizing them to the whole snapshot would commit a cardinality's worth of memory for
lists that hold ~`hotLimit` entries — and a shrink allocates a fresh array instead of copying a
prefix that the next sweep overwrites. The snapshot itself is walked through
`ConcurrentHashMap.forEach` rather than its entry set: the iterator allocates a 24B `MapEntry` per
entry (2.4MB per 100k-key tide, 48MB/s at a 50ms cadence) and its `Traverser`-driven `next()` is too
irregular for C2 to scalar-replace, while `forEach` hands the bin node to the collector directly.

**The sweep copies nothing.** The delivered `TideSnapshot` is already a flat structure-of-arrays, so
the promotion pass reads `counts[]` in place: the shipped shape re-packed every entry's
`(value, hash)` into two deliverer-side arrays (an 800KB copy plus 400KB of hashes and 100k `String`
dereferences per 100k-key tide) for a value that was already at `counts[i]`. The hash is now derived
only for the keys that survive a view's threshold filter — ~1k of 100k at `hotLimit` 1024 — and
cached in `splitHashes`, the one place the promotion pass would otherwise avalanche the same key
twice.

The occupancy bitmap, not the plain `size` field, is the deliverer's pending-work truth (published with
release, read with acquire); the bitmap is the O(1) skip test in front of it.

**Capacity drops are counted, not logged per key.** The cold path's soft cap increments
`coldCapacityDrops` and returns; a per-drop DEBUG line made a high-cardinality flood pay log
formatting and output on the miss path. The cumulative total is exposed as
`WaveCounter.coldCapacityDrops()` — a growing value with stable traffic means `capacity` is
undersized — and stays separate from the reporter's dead-worker, unroutable, routing-queue and
dispatcher counters.

### Cache-line layout of the two hot classes

`Reservoir` (one per delivery cycle) and `Ceils` (one per writer) are the two objects whose fields
sit under concurrent writes and reads from different cores, so both are laid out to keep a
read-mostly line away from a written one.

**Measured post-fix layouts.** Windows 11 (`10.0.29728`, `AMD64`), JDK `21.0.11+9-LTS-211` (HotSpot 64-bit, mixed mode, sharing; default VM flags aside from explicit oops mode), JOL 0.17 `ObjectLayoutAudit` over `benchmark/target/benchmarks.jar`:

| Class                   | Mode                               | Instance Size (B) | Header (B) | Internal Gaps (B) | External Gap (B) | Key Offsets / Padding                                              |
| ----------------------- | ---------------------------------- | ----------------: | ---------: | ----------------: | ---------------: | ------------------------------------------------------------------ |
| `WaveCounter.Reservoir` | `-XX:+UseCompressedOops` (ref 4 B) |               424 |         12 |    3 (`285..288`) |   4 (`420..424`) | `pad0=12..136, map@136, tablePad=140..272, approx@272, state@280`  |
| `WaveCounter.Reservoir` | `-XX:-UseCompressedOops` (ref 8 B) |               424 |         12 |    3 (`289..292`) |                0 | `pad0=12..136, map@136, tablePad=144..276, approx@280, state@276`  |
| `WaveCounter.Ceils`     | `-XX:+UseCompressedOops` (ref 4 B) |               320 |         12 |    3 (`305..308`) |   4 (`316..320`) | `pad0=12..136, writer=136..176, pad1=176..304, deliverer=304..316` |
| `WaveCounter.Ceils`     | `-XX:-UseCompressedOops` (ref 8 B) |               352 |         12 |    7 (`329..336`) |                0 | `pad0=12..136, writer=136..200, pad1=200..328, deliverer=328..352` |

Exact inheritance chains and zone boundaries:

- `WaveCounter.Reservoir` (`-XX:+UseCompressedOops`): `ReservoirPad0 [12..136] -> ReservoirTable [136..140] -> ReservoirTablePad [140..272] -> ReservoirCycle [272..285] -> Reservoir [288..420]` (`map@136(4)`, `t00@140(4)`, `t01..t16@144..272`, `approximateSize@272(8)`, `state@280(4)`, `bounded@284(1)`, `r01..r16@288..416`, `r00@416(4)`).
- `WaveCounter.Reservoir` (`-XX:-UseCompressedOops`): `ReservoirPad0 [12..136] -> ReservoirTable [136..144] -> ReservoirTablePad [144..276] -> ReservoirCycle [276..289] -> Reservoir [292..424]` (`map@136(8)`, `t01..t16@144..272`, `t00@272(4)`, `state@276(4)`, `approximateSize@280(8)`, `bounded@288(1)`, `r00@292(4)`, `r01..r16@296..424`).
- `WaveCounter.Ceils` (`-XX:+UseCompressedOops`): `CeilsPad0 [12..136] -> CeilsWriterFields [136..176] -> CeilsPad1 [176..304] -> Ceils [304..316]` (`lastSlot@136(4)`, `prevSlot@140(4)`, `size@144(4)`, `w00@148(4)`, `occupied@152(4)`, `keys@156(4)`, `counts@160(4)`, `tags@164(4)`, `lastKey@168(4)`, `prevKey@172(4)`, `q01..q16@176..304`, `resetRequested@304(1)`, `drained@308(4)`, `lock@312(4)`).
- `WaveCounter.Ceils` (`-XX:-UseCompressedOops`): `CeilsPad0 [12..136] -> CeilsWriterFields [136..200] -> CeilsPad1 [200..328] -> Ceils [328..352]` (`lastSlot@136(4)`, `prevSlot@140(4)`, `size@144(4)`, `w00@148(4)`, `occupied@152(8)`, `keys@160(8)`, `counts@168(8)`, `tags@176(8)`, `lastKey@184(8)`, `prevKey@192(8)`, `q01..q16@200..328`, `resetRequested@328(1)`, `drained@336(8)`, `lock@344(8)`).

All padding presence and >= 64 B separation checks pass in both oops modes.

**Four failures this shape prevents — each of them shipped.**

1. **A write to the sampled estimate invalidated the line a cold hit reads.** `map`, `state`, the
   120B of `p01..p16` and `approximateSize` were all declared in one class. HotSpot lays a class out
   in width groups (8-byte primitives, then 4-byte, then oops), so the pads were re-grouped _with_
   the field they were meant to separate: measured, `approximateSize` landed at 144 and `map` at 152
   — one line. Every unbounded first insert's `LOCK XADD` on the estimate therefore bounced the line
   every other writer reads with `res.map` (`~1.2ns` L1 hit versus `40-100ns` for the transferred
   line). Pads now live in parent classes, where HotSpot's superclass-first layout makes them push
   the next block down instead of being re-sorted into it.
2. **The leading pad was silently defeated.** `CeilsPad0` was 15 `long`s, which leaves the 4B hole
   after the 12B header free — and JDK 15+ reuses exactly those slots, so a subclass field took it:
   measured, `lastSlot` (a field the add path writes on every MRU update) sat at offset 12, i.e. the
   object's first 4 bytes shared a line with the allocation before it. A leading pad must fill the
   header hole itself (`p00`), and every block boundary must leave no gap a subclass field can
   backfill.
3. **Superclass interior and tail gaps let HotSpot backfill hot fields across pads in both oops
   modes.** Dual-mode JOL 0.17 `ObjectLayoutAudit` caught three backfills before the `WaveCounter`
   layout fix:
   - Under `-XX:+UseCompressedOops`, `CeilsWriterFields` ended at `prevKey@168(4)`, leaving a 4 B
     tail gap `172..176` where HotSpot backfilled `boolean Ceils.resetRequested` at `172` (separation
     `0 B` — the deliverer's flag landed on the writer's MRU cache line).
   - Under `-XX:-UseCompressedOops`, `ReservoirTable.m00@136(4)` before the 8 B ref `map@144(8)`
     left a 4 B interior gap `140..144` where HotSpot backfilled `int ReservoirCycle.state` at `140`
     (separation `-12 B` — the mutable CAS word shared a line with the read-only `map` ref).
   - Under `-XX:-UseCompressedOops`, `CeilsWriterFields` had only 3 `int`s (`136, 140, 144`) before
     the 8 B ref `occupied@152(8)`, leaving a 4 B interior gap `148..152` where HotSpot backfilled
     `boolean Ceils.resetRequested` at `148` (separation `-52 B`).
     Moving the 4 B pad `int` out of `ReservoirTable.m00` into `ReservoirTablePad.t00` closes both
     modes on `Reservoir`: under compressed oops `t00@140(4)` fills `ReservoirTable`'s 4 B tail gap
     ahead of `t01..t16@144..272`; under uncompressed oops `map@136(8)` is already 8 B-aligned with no
     gap and `t00@272(4)` lands after `t01..t16@144..272`, preserving the full 128 B pad. Adding
     `int w00` to `CeilsWriterFields` rounds its `int` block to 4 fields (`16 B`, `136..152`), closing
     both the uncompressed interior gap and the compressed tail gap so `CeilsPad1` stays strictly
     between `CeilsWriterFields` and `Ceils`.
4. **The deliverer's flag was on the writer's hottest line.** Rejected: moving `resetRequested` into
   the writer block to save the second line the add path loads. Both lines belong to the writer's
   own object and stay in L1 (the extra load is an L1 hit on a line the object's other fields
   already brought in), whereas a deliverer store of the flag into that block invalidates
   `lastKey`/`lastSlot`/`size` on every stale-set tide. Owner: `ReservoirPad0`, `ReservoirTable`,
   `ReservoirTablePad`, `ReservoirCycle`, `CeilsPad0`, `CeilsWriterFields`, `CeilsPad1`.

### What not to change

- The hot path's single-writer protocol is the correctness argument: the owner is the only writer
  of a slot's key and count, and the drain derives its residual from its private `drained[]`
  baseline. Letting a drain clear a slot (or take a count) re-opens the writer/teardown race the
  ownership split closes; making the add an atomic read-modify-write re-introduces a lock-prefixed
  instruction and a per-tide re-claim on the hottest path.
- `opMaxCount`, `hotLimit` and the quiescence window are measured knees. Changing one is a
  measurement task, not a style edit.
- Promotion, the beacon and the floor governor are routing decisions. They must never be consulted
  for a correctness decision — the counts in the shared table are the truth.
