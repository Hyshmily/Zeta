# Transport, Topology, Health & Reporting

[← Design Decisions Index](../design-decisions.md)

Direct gRPC HTTP/2 streams, wire codec, consistent-hash topology, Worker heartbeats/cluster health, and App-to-Worker reporting (`transport-grpc`, `common/transport`, `common/reporting`).

## Contents

- [Transport](#transport)
  - [Stream topology and sync routing](#stream-topology-and-sync-routing)
  - [Framing, backpressure and session lifecycle](#framing-backpressure-and-session-lifecycle)
  - [Discovery, reconnects and wire bounds](#discovery-reconnects-and-wire-bounds)
- [Topology](#topology)
- [Heartbeat and health](#heartbeat-and-health)
- [Reporting](#reporting)

## Transport

### Stream topology and sync routing

**Direct streams, no broker.** Every App instance dials every Worker; reports and cache-sync frames
travel up one stream, decisions and membership frames travel down the other. A broker was removed
because nothing used its durable or redelivery semantics — reports carry per-window deltas fenced by
the target incarnation, decisions are broadcast once with a per-key version, and both planes already
converged through TTL. What the broker actually provided was a rendezvous, and a connection to the
peer that owns the key provides the same thing with nothing to deploy. Owner: `GrpcTransport`,
`GrpcWorkerServer`.

**Two HTTP/2 streams per connection, not one.** The uplink carries reports and cache-sync frames;
the downlink carries decisions, heartbeats and snapshots. The split is not about head-of-line
blocking — one HTTP/2 stream gives each direction its own window too — it is about the two
directions having different flow-control policies in kind. The uplink _pulls_ a bounded number of
messages and refuses at the window: its bound is a memory bound, because gRPC deframes each granted
message before the handler runs. The downlink _queues_ under a per-session frame and byte budget and
drops on overflow: its bound is a loss policy, because a peer that stops reading must not stall the
fan-out. One call would force one policy on both, and would give a session's lifetime and the
stateless ingest a single close event. Owner: `TransportMethods`, `SessionRegistry`,
`GrpcWorkerServer`.

**An App connects to every Worker (N×M).** A decision is emitted by the Worker that owns the key,
and an App instance keeps its own L1, so any instance may need any Worker's decision. Relaying
between Workers would be a hand-built broker: membership, forwarding and loop prevention. The cost is
one TCP connection per pair, which gRPC multiplexing makes cheap. Owner: `GrpcAppLinks`.

**Discovery enumerates endpoints; each connection learns its Worker's node id from the greeting.**
The App's Worker endpoints come from the public, zero-dependency `WorkerDiscovery` SPI
(`io.github.hyshmily.zeta.transport.WorkerDiscovery` and `WorkerEndpoint(String host, int port)`):
`resolve()`, `default boolean isDynamic()` (`false` for `FixedWorkerDiscovery` to skip polling;
`true` for `DnsWorkerDiscovery`), and `default AutoCloseable subscribe(Runnable onChange)` for push
triggers (such as EndpointSlice, Nacos, or Consul watches). `GrpcAppLinks` subscribes to
`subscribe(Runnable)`, coalesces push triggers onto its scheduler, and unsubscribes cleanly on
`close()`. Built-in discovery is selected from `zeta.workers` (static `host:port` entries or a
single `dns://` URI), while registering a `@Bean WorkerDiscovery` automatically activates cluster
planes and gRPC transport via `ConfigurationPhase.REGISTER_BEAN` without requiring `zeta.workers` or
`zeta.cluster.enabled=true` (`zeta.cluster.enabled=false` and `zeta.worker.enabled=true` still
disable it). Dynamic resolvers poll on `zeta.transport.discovery-refresh` (default `30s`, `>= 1ms`).
Every resolved endpoint still gets its own channel,
because a report must land on the Worker that owns the key and a decision comes back from that same
Worker. A `dns:///` channel with round-robin would treat StatefulSet pods as interchangeable and
split one key's counts across windows, and a single load-balanced downlink would receive only one
Worker's decisions. The greeting heartbeat the Worker queues before a session becomes reachable
carries its authoritative node id; the links bind that connection to the id before forwarding the
frame to the health view, so the routing map and the ring learn a Worker from the same frame. A
connection reporting a new id rebinds and evicts its old id from health; a second connection
claiming an id already bound to another transport is refused with one WARN. The failure this closes:
the previous shape made callers type each Worker's node id into `workers[].node-id` (and required
SRV target labels to equal `zeta.worker.node-id`); a one-character mismatch connected, exchanged
heartbeats and ran the ring, yet `GrpcReportSink.publish` looked up an id absent from `byNodeId`
and returned null — every report silently lost. An empty or failed resolution keeps every live
stream: a DNS blip must not close half the topology. Owner: `WorkerDiscovery`, `WorkerEndpoint`,
`FixedWorkerDiscovery`, `DnsWorkerDiscovery`, `GrpcAppLinks`, `ZetaGrpcTransportAutoConfiguration`.

**Cache-sync is sent to a small rotating Worker window, not every Worker.** In a full mesh every App
instance holds a session on every Worker, so one Worker's relay already reaches every peer. Crossing
all W Workers delivered the same frame W times to every App and multiplied parsing and dispatch work
by W; the default is one target with failover on a refused stream. A partial topology — a peer
connected only to a Worker this instance cannot reach — is the reason `GrpcSyncSink`'s `targets`
parameter can be raised above one (production auto-configuration wires `1`).
Delivery stays best-effort: a peer that missed the frame converges through its hard TTL, and a
duplicate is harmless under the per-key version guard. Owner: `GrpcSyncSink`, `SyncReceiver`.

**The sync sink rotates over a published array, not the live map view.** `GrpcAppLinks` republishes a
`GrpcTransport[]` after every refresh that changed the connection map, and one send walks that array
once from a rotating offset. The previous shape held `byNodeId().values()` and walked it twice — a
`size()`-based first pass over the tail, then a wrap-around pass over the head. That view is weakly
consistent: a refresh that added or removed a Worker between the two passes, or a resize that
reordered the bins, shifted the ordering, so one Worker could be offered the frame twice while a
healthy one was skipped for good. With `targets` above one the duplicate then satisfied the
window — two accepts from one distinct Worker — and the peer behind the skipped connection never saw
the frame. The array also removes a per-send iterator and a linear skip of `start` elements. Owner:
`GrpcAppLinks`, `GrpcSyncSink`.

**Every downlink tag has exactly one dispatcher arm.** The downlink switch is the complete routing
table: `TAG_DECISION` and `TAG_HOT_SNAPSHOT` to the `WorkerListener` (a live decision and the
connection-time snapshot of the same lease table), `TAG_SYNC` to the `SyncReceiver`, and
`TAG_HEARTBEAT` to the health view and ring. `TAG_BATCH` is not a plane arm: `GrpcAppLinks.onFrame`
unwraps it with `WireCodec.decodeFrameBatch` and routes each validated inner frame back through
the same switch (and its link-state binding rules), so batches never enter the dispatcher as a
fourth message kind. A tag without an arm is not ignored traffic — it is a silently dropped plane.
The `sync` arm is what makes cross-instance REFRESH/INVALIDATE reach the receiver; without it every
sync frame fell into the default debug line while the sender's `send` still reported success, so
the instances diverged until their hard TTL. Owner:
`ZetaGrpcTransportAutoConfiguration.DownlinkDispatcher`, `GrpcAppLinks`.

**The downlink planes are resolved and the links opened from a lifecycle callback.** `ZetaAutoConfiguration.zetaPolicyFinalizer`
freezes the key-policy store and attaches the renewal scheduler in
`afterSingletonsInstantiated`, and those callbacks run in bean-definition order. This configuration is
ordered _before_ the cluster planes so the sinks it publishes gate them with `@ConditionalOnBean`,
which put the link start ahead of the freeze: the first HOT or REFRESH frame of a freshly started App
reached a store that was not frozen and a keep-warm scheduler that was not attached yet, and both
silently skipped their work — a warm-up that never happened, with nothing in the log. Starting the
links from `SmartLifecycle` puts the same two steps (resolve the dispatcher, open the streams) after
every initializing-singleton callback by construction, and still before the first frame: nothing is
subscribed until `start()`. Stopping only refuses new downlink callbacks and leaves the outbound channels open, because the Web server is still draining and those requests still broadcast sync frames; the links themselves close from the bean's `destroyMethod`, after the reporter, the broadcast buffer and the send executor have stopped — dependents are destroyed before the bean they depend on.
Owner: `ZetaGrpcTransportAutoConfiguration.grpcLinksBootstrap`,
`ZetaAutoConfiguration.zetaPolicyFinalizer`.

**A session replaces the report fence.** A reconnect rebuilds both directions, and the outbound
report buffer dies with the connection, so a pre-restart window cannot be replayed into the new
incarnation. That is also why `ReportMessage.targetEpoch` is still checked on the receiving side: a batch that crosses an incarnation fence is refused by `ReportConsumer.acceptHeader` instead of confirming HOT from a previous incarnation's traffic. The fence is structural for a live connection and a field check for anything the dispatcher still holds. Owner: `GrpcTransport`,
`GrpcAppLinks`.

### Framing, backpressure and session lifecycle

**A frame is one pre-encoded array whose first byte is its plane tag (`v9`).** The plane that owns a
message encodes it in one pass — `[tag][fields…]`, fixed-width big-endian numbers, varint lengths,
UTF-8 strings — and the transport routes it without decoding full payloads. No protobuf, no
compiler, no JSON and no header vocabulary; three Jackson `ObjectMapper`s and the escaping of
`\u0000` cache keys are gone with the JSON bodies. Both streams authenticate tenant, pool group, and
instance identity once at `startCall` via call metadata (`x-zeta-app-name-bin`, `x-zeta-group-bin`,
`x-zeta-instance-id-bin`, and optional `x-zeta-auth`), so `v9` carries no per-frame `appName`. The
`DOWNLINK` RPC signature is `SERVER_STREAMING<WireFrame, WireFrame>`: its request carries
`WireFrame(TAG_SUBSCRIBE = 7)` (`flags`: bit 0 `WILDCARD`, bit 1 `ADDITIVE`; bits 2..7 must be `0`;
max `4_096` prefixes; `TransportMethods.Empty` is removed), giving the Worker the App's exact
subscription before `openIfAccepting` and `TAG_HOT_SNAPSHOT` (eliminating the connect-time snapshot
race and extra round-trip). `UPLINK` (`CLIENT_STREAMING<WireFrame, Ack>`) carries `TAG_REPORT (1)`,
`TAG_SYNC (2)`, and live additive `TAG_SUBSCRIBE (7)`. `TransportMethods.SERVICE` carries a `v9`
segment (`io.github.hyshmily.zeta.transport.v9.Transport`), so mixed-version peers fail fast with
`UNIMPLEMENTED` instead of mis-decoding frames. Owner: `WireFrame`, `WireCodec`, `TransportMethods`,
`SessionRegistry`.

**A batch is a fully validated frame, never nested and never half-decoded.** `TAG_BATCH = 6`
(`TAG_COUNT = 8` with `TAG_SUBSCRIBE = 7`) wraps up to `MAX_BATCH_FRAMES = 128` non-batch,
non-subscribe frames with layout `[TAG_BATCH][count:varint]([len:varint][frameBytes])*count`.
`encodeFrameBatch` and `decodeFrameBatch` forbid both `TAG_BATCH` and `TAG_SUBSCRIBE`.
`WireCodec.decodeFrameBatch` validates the whole bundle before invoking its consumer for any inner
frame — packing each entry's validated offset and length into a single `long[]` span array rather
than two parallel `int[]` arrays — checking tag, count bounds, each entry's positive length and
bounds, the non-nesting rule, and exact payload consumption (no trailing bytes). All `WireCodec`
decoders throw `IllegalArgumentException` on structural, tag, flag, count, truncation, or
trailing-byte corruption (semantic filters such as `ReportGate` returning `false` or self-origin
`decodeSync` return `null`; `decodeHotSnapshot` and `decodeBatch` skip individual invalid entries
while still throwing on frame-structure errors). Both `GrpcAppLinks.onFrame` and
`DownlinkDispatcher.accept` catch `IllegalArgumentException` around `WireCodec.decodeHeartbeat` so
one corrupt heartbeat inside a `TAG_BATCH` cannot abort valid frames behind it.
`ByteReader.readVarInt` and `readVarLong` inline the common single-byte non-negative fast path
(`first >= 0`) ahead of the multi-byte loop. `frame-batch.hex` is the golden vector for the
encoding. Owner: `WireFrame`, `WireCodec`, `ByteReader`, `GrpcAppLinks`,
`ZetaGrpcTransportAutoConfiguration`.

**Measured layout (`WireFrame`).** Windows 11 (`10.0.29728`, `AMD64`), JDK `21.0.11+9-LTS-211` (HotSpot 64-bit, mixed mode, sharing; default VM flags aside from explicit oops mode), JOL 0.17 `ObjectLayoutAudit` over `benchmark/target/benchmarks.jar`:

| Mode                               | Instance Size (B) | Header (B) | Internal Gaps (B) | External Gap (B) | Key Offsets / Padding |
| ---------------------------------- | ----------------: | ---------: | ----------------: | ---------------: | --------------------- |
| `-XX:+UseCompressedOops` (ref 4 B) |                16 |         12 |                 0 |                0 | `bytes@12(4)`         |
| `-XX:-UseCompressedOops` (ref 8 B) |                24 |         12 |      4 (`12..16`) |                0 | `bytes@16(8)`         |

Compressed oops fits the single `byte[]` reference in the 4 B header hole (16 B, zero waste); uncompressed oops adds a 4 B alignment gap at `12..16` for a 24 B wrapper.

**A slow session drops, never blocks, and control outranks sync.** Each session owns two outbound
queues: control (decisions and heartbeats) bounded by frame count, and sync bounded by frame count
and payload bytes. The drain always empties control first, so a burst of large cache-sync frames can
neither exhaust the byte budget a decision needs nor put a zero-byte heartbeat behind a megabyte of
sync traffic. The byte bound still stops one frame from multiplying by every session of a tenant; the
frame bound catches a long run of tiny decisions. A peer that stops reading must not stall the funnel
that serves every other peer. Owner: `SessionRegistry`, `TransportTuning`.

**A stream that is not ready gets no drain task, and its readiness writes on the drain pool.** The
offer queues the frame and returns; the `onReady` callback is the only wake-up. Scheduling a drain
anyway bought nothing — the task would test `isReady`, fail, and exit — while putting one task per
broadcast frame onto the executor this session shares with every healthy peer's uplink callback.
That is how a single App that stopped reading degraded the whole Worker: its backlog turned the
shared pool into a queue of no-op tasks, and the report path of every other App queued behind them.
The callback that reports readiness claims the single-writer token and hands the backlog to the
drain pool instead of writing it: many stalled peers recover at once, and draining there would run
every one of their backlogs on the pool that dispatches inbound frames. Owner:
`SessionRegistry.Session.resume`.

**An idle session is written by its offerer; a session with a backlog is never written by the
broadcaster.** `broadcast` runs on `DecisionDispatcher`'s single drain thread, so a write performed
there — or a session monitor held across a write — prices every peer's delivery at the slowest
peer's write speed. `Session.offer` therefore hands the write to whoever holds the single-writer
token (`draining`) and never writes a _backlog_: an idle, ready session is written on the offering
thread with no queue entry at all (two short critical sections, one `isReady`), while anything
offered to a session that already has frames queued is appended and drained by the pool, in batches
bounded by a frame budget, re-queued when the budget runs out. The pool budget is 64 and the inline
one is exactly the frame the caller was handed, because the offering thread is not always the
broadcaster: the Worker's control-plane thread offers a heartbeat through the same path, and a
larger inline budget let that heartbeat write the sync frames queued behind it — up to seven frames
of cache invalidation on the thread that must keep the membership cadence. The failure this closes
is head-of-line blocking on the decision funnel: a peer that stalled for a second accumulated a
backlog, and a drain that held its monitor for the whole backlog made `broadcast` wait behind that
monitor, so one recovering App delayed decisions for every instance of the tenant. Because writes
happen outside the monitor, `close()` cannot call `onCompleted` itself while a write is in flight;
it marks the session closed and the writer finishes the stream when it observes that flag, which
keeps `onNext` and `onCompleted` from overlapping on one call. That delegation is a promise the
writer honours on **every** exit that releases the token — the refill, the budget exhaustion, and
the inline write — and a drain pool that refuses the next batch cannot be told apart from a
delivered one: reporting the offer as queued counted a HOT as `Delivery.SENT` in the broadcaster's
ledger and kept its seat, so the frame was lost _and_ the live HOT it belonged to was suppressed for
the lease. A refused task now closes the session and fails the offer. Owner:
`SessionRegistry.Session`.

**A displaced session's close is identity-checked.** The index is one flat `instance -> session`
map: the endpoint refuses a handshake for any tenant but its own, so a second level would group
sessions no broadcast can distinguish. A reconnecting instance replaces its predecessor in one map
operation, and deregistration removes only the exact session object it belongs to. Keying the index
by instance and removing by instance value made a late close from the old stream delete the new one:
the stream stayed alive at HTTP/2 and the Worker never broadcast to it again, so the App kept a
healthy connection that received no decision. Closing a displaced session also runs outside
`registryLock`: its gRPC cancel callback re-enters the registry, and a callback under the index lock
is a lock-order inversion against the open that holds it while publishing. Owner: `SessionRegistry`.

**The fan-out routes through a published, immutable snapshot.** `SessionRegistry` groups sessions
by canonical `PrefixSubscription` into `SubscriptionBucket`s and publishes an immutable
`RoutingSnapshot` (wildcard bucket, compressed Radix prefix trie with bucket lists, all-bucket
array, and stats) under `registryLock` on every open, close, or subscription move; readers
(`sendKey`, `sendPrefix`, `hasSubscriberFor`) walk that snapshot without taking the registry lock.
Each `Session` is pinned to a permanent `DeliveryShard` (`hash(instanceId) & (S - 1)`) whose single
drainer walks per-shard session slices, so no per-frame view object, iterator, or empty bin is
allocated. Registration publishes the session into `sessionsByInstance` only after its bucket and
the routing snapshot are in place, so a reader that sees the session also sees its subscription.
Owner: `SessionRegistry`, `SessionRegistry.RoutingSnapshot`, `SessionRegistry.DeliveryShard`.

**Two-stage `SubscriptionBucket -> DeliveryShard` pipeline, Radix Prefix Trie, and `batch-linger` micro-batcher.**
`SessionRegistry` uses one unified architecture (zero-arg `new SessionRegistry()` uses `S = 1`,
`batchLingerMillis = 0`, inline fan-out, and `lingerScheduler = null`, keeping unit and Lincheck
tests thread-free and deterministic; `GrpcWorkerServer` uses `S = highestOneBit(clamp(cores, 2, 16))`).

- **Immutable `RoutingSnapshot` (lock-free, zero-alloc reads):** Rebuilt under `registryLock` on
  open, close, or `TAG_SUBSCRIBE` update. Holds `SubscriptionBucket[] allBuckets` (dense
  `bucketId`), `@Nullable SubscriptionBucket wildcardBucket`, and a compressed `RadixNode prefixTrie`
  mapping each subscribed prefix to matching `SubscriptionBucket[]`. `sendKey` visits
  `wildcardBucket` plus ancestor nodes along `key` with zero deduplication needed (every bucket's
  `PrefixSubscription` is sorted and prefix-free, so no bucket appears on two ancestors of one key).
  `sendPrefix` handles two-way overlap for `INVALIDATE_PREFIX` and LCP-routed sync batches —
  including mid-edge matches (query `"orders:"` hitting edge `"orders:v1:"` collects the whole
  `"orders:v1:"` subtree) — deduplicating buckets via a unified `collectSubtree`/`emitNode` walk
  using a stack `long seenMask` when `allBuckets.length <= 64` (`long[] seenWords` fallback above
  64).
- **`SubscriptionBucket` linger micro-batching (1 encode per bucket):** One bucket exists per
  canonical `PrefixSubscription`, holding `Session[][] sessionsByShard` (length `S`), `totalSessions`,
  small lazy-sized `controlQueue` (`cap = 4_096`, init `4`), `syncQueue` (`cap = 4_096`, `16 MiB`,
  init `4`), and `int immediateControlCount`. State machine (`@GuardedBy("this")`): `IDLE`,
  `LINGERING` (monotonic `lingerGen`), and `DRAINING`. `TAG_DECISION` and `TAG_SYNC` linger up to
  `zeta.transport.batch-linger` (default `2ms`, valid `[0ms, 100ms]`, Worker-only) unless queue
  reaches `32` frames or `64 KiB` (`maxBatchBytes`), eliminating the `0ms`-drain `AvgBatch ≈ 1.0–2.9`
  starvation measured in the P0 baseline below. `TAG_HEARTBEAT`, `TAG_HOT_SNAPSHOT`, direct
  single-session sends, and `batchLingerMillis == 0` expedite immediately (`lingerGen++`). Stale
  linger timers check `lingerArmed && gen == lingerGen` and exit without `Future.cancel()`
  contention. `GrpcWorkerServer.start()` creates the single daemon `zeta-grpc-linger` scheduler
  (`setRemoveOnCancelPolicy(true)`) only when `batchLingerMillis > 0`, tears it down on start failure,
  and calls `shutdownNow()` in `close()` after `closeAll()`.
- **Permanent `DeliveryShard`s, direct `FrameSender.Target`, and strict lock order:** Every
  `Session` is pinned to `shardIndex = (int) (Hashes.mix64(instanceId) & shardMask)` for its full
  lifetime (invariant across `moveSession`) and implements `FrameSender.Target` directly, storing
  its owning `DeliveryShard` reference instead of separate `shardIndex`/`maxBatchBytes`/`onClosed`
  fields (64 B under CompressedOops, with `controlPending(4)` and lazily allocated `syncPending`).
  Implementing `FrameSender.Target` directly eliminates per-open `this::onClosed` and per-call
  wrapper allocations and fixes `HotSnapshotPublisher.deduplicate`'s `IdentityHashMap` so concurrent
  open and prefix-widen events for the same session coalesce to one snapshot instead of sending
  duplicate snapshots; `PrefixSubscription.prefixCount()` provides an O(1) prefix count without
  materializing the immutable set. Lock order is strictly `registryLock -> bucketLock (at most 1) ->
shardLock`; `sessionLock` (`synchronized (session)`) is never acquired inside any of them.
  `SubscriptionBucket.drainOneBatch()` pops `[F1..Fk]`, encodes `TAG_BATCH` **once**, and enqueues
  `ShardDispatch(out, sessionsByShard[s], shardExclude, weight, sync)` into each non-empty
  `DeliveryShard[s]` while holding `bucketLock` (checking `membersByShard[s].containsKey(exclude)` in
  O(1) and passing `null` when the excluded instance is not on shard `s`), then wakes shards outside
  locks. Direct single-session `FrameSender.Target.send(frame)` (`HotSnapshot` chunks) bypasses
  `SubscriptionBucket` straight into `session.shard`'s control queue, preventing chunk splitting
  across `moveSession` and `fromBucket` eviction races. Mixed-origin sync batches with
  `totalSessions > 4` (`EXACT_EXCLUDE_THRESHOLD`) encode one shared `TAG_BATCH` with
  `exclude = null` (dropping self-origin in `WireCodec.decodeSync`); `<= 4` dispatch per-frame for
  exact wire exclusion.
- **Atomic `moveSession` carryover:** Under `registryLock`, lock `fromBucket`, remove `session` and
  rebuild `sessionsByShard[s]`, extract remaining queued frames (filtering
  `exclude != session.instanceId()`) into `shards[s]` as `ShardDispatch.direct(..., session)`, and
  evict + `closeQueue()` if `fromBucket` is empty; then lock `toBucket` and add `session`, rebuild
  `RoutingSnapshot`, unlock, and wake `shards[s]`. Result: every `session.offer()` is serialized by
  one `DeliveryShard[s]` with strict FIFO `(pre-move) < (carryover) < (post-move)`. Drops at bucket
  enqueue, shard enqueue, or `session.offer` all charge `dropped.addAndGet((long) weight * missed)`.
- **`Session.drain(budget)` backlog coalescing:** When draining a recovering session's backlog,
  coalesces up to `32` consecutive non-`TAG_BATCH` batchable frames (within `maxBatchBytes`) into one
  `TAG_BATCH`, allocating the scratch `WireFrame[]` buffer locally only when `queue.size() > 1` so
  idle sessions retain the P0 `~13.3 KiB/conn` heap footprint. `drainPending(timeoutMs)` expedites
  every lingering bucket, awaits snapshotted buckets, then awaits all `DeliveryShard`s up to
  `deadline`, restoring interrupt state so graceful shutdown strands zero frames.
  Owner: `SessionRegistry`, `GrpcWorkerServer`, `TransportProperties`, `TransportTuning`.

#### Measured P0 Baseline & Downlink Bottleneck Attribution (Rule 15)

Pre-P1 single-Worker real-socket fan-out baseline (`WorkerFanoutStressHarness`, `0ms` drain
linger, no prefix filtering, `P=10` uniform prefix subscribers, `Waste% = 90.0%` cluster-wide):

- **Environment:** `Intel(R) Core(TM) Ultra 9 285H` (16 cores / 16 logical), `31.4 GiB` RAM,
  Windows 11 `10.0.29728 (amd64)`, `OpenJDK 64-Bit Server VM 26+35-2893` (`JAVA_HOME=D:\Java\jdk-26`),
  Maven `3.9.14`; Worker `-Xmx1g -XX:+UseG1GC`, Client `-Xmx2g -XX:+UseG1GC`,
  `maxFrame=8388608B`, `outboundCap=256`, `syncQueueBytes=1048576B`, `flowControlWindow=262144B`,
  `keepAlive=30000ms`, `warmup=1000ms`, `duration=2000ms`, `tailWait=1000ms`, `idle=2000ms`,
  `clientPrefetch=4096`.
- **Reproduce:**
  `java -cp benchmark/target/benchmarks.jar io.github.hyshmily.zeta.benchmark.WorkerFanoutStressHarness --suite all --worker-xmx 1g --client-xmx 2g --gc G1GC --warmup-ms 1000 --duration-ms 2000 --tail-wait-ms 1000 --idle-ms 2000 --idle-n 100,500,1000,2000 --decision-n 50,200,500,1000,2000 --decision-m 100,500,1000,5000,10000 --sync-n 200,500,1000,2000 --sync-m 500,1000,5000,10000`

_Idle connection scaling (`M = 0`):_

|    N | Connect ms | Live | Heap Used (MiB) | Heap Comm (MiB) | Threads | CPU Cores |
| ---: | ---------: | ---: | --------------: | --------------: | ------: | --------: |
|  100 |        732 |  100 |            12.8 |            20.0 |      73 |      0.02 |
|  500 |        260 |  500 |            20.3 |            63.0 |      73 |      0.00 |
| 1000 |        312 | 1000 |            32.3 |            63.0 |      73 |      0.01 |
| 2000 |        635 | 2000 |            37.5 |            63.0 |      73 |      0.00 |

_(Connection count is not the bottleneck: 2,000 idle streams hold `~13.3 KiB/conn` marginal heap and `0.00` cores.)_

_Active decision broadcast matrix (`HOT/COOL` 50/50, 1 emitter, selected saturation/collapse sweep):_

|    N | Target M | Deliv/s | Deliv% | Outer/s | AvgBatch |     Drop | Lat p50/p99 (us) | W-CPU (fanout/drain/netty) | W-Alloc MiB/s |
| ---: | -------: | ------: | -----: | ------: | -------: | -------: | ---------------: | -------------------------- | ------------: |
|   50 |     1000 |   49975 | 100.0% |   40506 |     1.23 |        0 |          295/721 | 2.72 (0.34/0.00/2.31)      |          36.8 |
|   50 |     5000 |  249875 | 100.0% |  188703 |     1.32 |        0 |         246/1442 | 9.61 (1.21/0.00/7.96)      |         170.3 |
|  200 |     1000 |  199900 | 100.0% |  139291 |     1.44 |        0 |         721/1966 | 7.01 (0.65/0.00/6.30)      |         122.7 |
|  200 |     5000 |  999401 |  99.9% |  215910 |     4.63 |        0 |       1180/62915 | 9.81 (0.69/0.00/8.09)      |         191.8 |
|  500 |      500 |  249767 |  99.9% |  219073 |     1.14 |        0 |       1966/18874 | 9.12 (0.50/0.00/8.59)      |         191.0 |
|  500 |     1000 |  499270 |  99.9% |  248902 |     2.01 |        0 |       1966/23069 | 9.38 (0.37/0.00/8.97)      |         216.2 |
|  500 |     5000 | 2493514 |  99.7% |  563231 |     4.43 |        0 |       2884/27263 | 8.95 (0.58/0.00/7.97)      |         447.9 |
|  500 |    10000 | 4910101 |  98.2% |  697802 |     7.04 |    13324 |      5767/218104 | 8.35 (0.61/0.13/7.10)      |         544.9 |
| 1000 |      500 |  498385 |  99.7% |  302589 |     1.65 |        0 |       4719/46137 | 8.53 (0.43/0.00/8.08)      |         255.9 |
| 1000 |     5000 | 4971616 |  99.4% |  495072 |    10.04 |        0 |      5767/150995 | 8.46 (0.45/0.05/7.77)      |         397.3 |
| 1000 |    10000 | 6872544 |  68.7% | 1319092 |     5.21 |  4746631 |    184549/436208 | 8.39 (0.55/0.72/6.13)      |        1002.1 |
| 2000 |      100 |  199249 |  99.6% |  193698 |     1.03 |        0 |       7864/54526 | 8.29 (0.50/0.00/7.78)      |         168.7 |
| 2000 |     5000 | 6891461 |  68.9% | 1183783 |     5.82 |  4341629 |   301990/1006633 | 8.43 (0.47/0.63/6.16)      |         907.6 |
| 2000 |    10000 | 8613052 |  43.1% | 1197299 |     7.19 | 21018495 |   503316/1006633 | 8.96 (0.54/0.83/6.29)      |         890.3 |

_Key ablations (`sync` exclude spread, slow consumers, prefix skew):_

| Case                                 |    N |    M | Deliv/s | Deliv% | Outer/s | AvgBatch |  Drop | Lat p50/p99 (us) | W-CPU (fanout/drain/netty) | W-Alloc MiB/s |
| ------------------------------------ | ---: | ---: | ------: | -----: | ------: | -------: | ----: | ---------------: | -------------------------- | ------------: |
| `sync(ex=null, e=1)`                 | 1000 | 5000 | 4850668 |  97.0% |  575932 |     8.42 |    11 |     15729/251658 | 8.12 (0.61/0.02/5.84)      |         446.1 |
| `sync(ex=1, e=1)`                    | 1000 | 5000 | 4845124 |  96.9% |  964279 |     5.02 | 79191 |     11534/369099 | 8.75 (1.10/0.06/7.09)      |         726.0 |
| `sync(ex=1000, e=1)`                 | 1000 | 5000 | 4838305 |  96.8% |  768593 |     6.30 | 17608 |      7864/301990 | 8.81 (0.59/0.09/7.81)      |         595.5 |
| `sync(ex=1000, e=4)`                 | 1000 | 5000 | 4961029 |  99.2% |  656051 |     7.56 |     0 |      5767/125829 | 8.68 (0.62/0.02/7.99)      |         519.4 |
| `slow=0` (decision)                  |  500 | 2000 |  998266 |  99.8% |  208204 |     4.79 |     0 |       2359/37749 | 8.39 (0.49/0.00/7.50)      |         179.1 |
| `slow=5` (HTTP/2 window closed on 5) |  500 | 2000 |  988586 |  98.9% |  199038 |     4.97 |   453 |       2884/23069 | 8.47 (0.57/0.00/7.15)      |         173.1 |
| `skew=uniform` (`P=10`)              |  500 | 5000 | 2494287 |  99.8% |  268780 |     9.28 |     0 |      4719/125829 | 8.09 (0.71/0.01/5.81)      |         221.8 |
| `skew=hotprefix50` (`P=10`)          |  500 | 5000 | 2494423 |  99.8% |  407970 |     6.11 |  1604 |      2359/150995 | 9.22 (0.59/0.01/8.29)      |         334.5 |

- **JFR root-cause at saturation knee (`N=500, M=2000`, 5s profile; `998,903 ev/s`, `Outer/s=218,213`, `AvgBatch=4.58`, `W-CPU=9.00 cores`, `netty=7.98`, `fanout=0.49`, `W-Alloc=187.2 MiB/s`):** `NettyServerStream$Sink.writeFrame` (`13.00%`), `LockSupport.unpark` (`6.60%`), `SessionRegistry$Session.write` (`6.40%`), `ConcurrentLinkedQueue.offer` (`4.40%`), `WEPollSelectorImpl.wakeup` (`3.60%`). All frame + `TAG_BATCH` encoding (`ByteWriter.<init>`) is only `1.76%` of allocation.
- **Knees:** CPU/latency saturation (`~8.4–9.8` core wall, `p99` jumps from `<5ms` to `19–63ms`) hits at `N=50 @ M≈3–4k`, `N=200 @ M≈1–2k`, `N=500/1000 @ M≈300–500`, `N=2000 @ M<100`; drop collapse hits at `N=500 @ M=10k`, `N=1000 @ M=5k–10k`, `N=2000 @ M=5k`. Doubling `AvgBatch` (`N=1000, M=5000` `AvgBatch=10.04` vs `N=500, M=5000` `AvgBatch=4.43`) delivered 2× events with less CPU (`8.46` vs `8.95`) and less allocation (`397.3` vs `447.9 MiB/s`), confirming linger micro-batching plus prefix routing as the dominant levers.

#### Measured Post-P1 Verification (Rule 15)

Measured with the same harness, machine, and JDK as the P0 baseline above (`--warmup-ms 1000
--duration-ms 2000 --tail-wait-ms 1000 --prefixes 10 --worker-xmx 1g --client-xmx 2g --gc G1GC`):

- **Wildcard** (`--subscriptions wildcard --batch-linger-ms 2`):
  `java -cp benchmark/target/benchmarks.jar io.github.hyshmily.zeta.benchmark.WorkerFanoutStressHarness --suite decision --subscriptions wildcard --batch-linger-ms 2 --prefixes 10 --decision-n 500,1000,2000 --decision-m 100,300,500,1000,5000`
- **P=10 prefix-scoped** (`--subscriptions prefix --batch-linger-ms 2`, each App subscribes to
  `svc{i % 10}:` and the Worker emits through `sendKey`, the production `WorkerBroadcaster` path):
  same command with `--subscriptions prefix` and `--decision-m 100,300,500,1000,5000,10000`.
  `Deliv%` is relative to `N * M`: the `~10%` rows mean every targeted subscriber received the
  frame (`Waste% = 0.0%`, versus `90.0%` for wildcard).

_Wildcard post-P1 decision broadcast (`batchLinger = 2ms`, HOT/COOL 50/50, 1 emitter):_

|    N |    M |   Deliv/s | Deliv% | Outer/s | AvgBatch | Drop | Lat p50/p99 (us) | W-CPU cores (fanout/drain/netty) | W-Alloc MiB/s |
| ---: | ---: | --------: | -----: | ------: | -------: | ---: | ---------------: | -------------------------------- | ------------: |
|  500 |  100 |    49,975 | 100.0% |  49,975 |     1.00 |    0 |        4719/6816 | 2.33 (0.19/0.00/2.01)            |          43.6 |
|  500 |  300 |   149,663 |  99.8% |  81,232 |     1.84 |    0 |        4719/6816 | 3.56 (0.18/0.00/3.30)            |          71.0 |
|  500 |  500 |   249,706 |  99.9% |  93,103 |     2.68 |    0 |        4719/9437 | 3.86 (0.29/0.00/3.44)            |          81.1 |
|  500 | 1000 |   498,458 |  99.7% |  88,656 |     5.62 |    0 |        3932/6816 | 3.82 (0.29/0.00/3.42)            |          77.5 |
|  500 | 5000 | 2,494,852 |  99.8% | 135,453 |    18.42 |    0 |        3408/6816 | 5.74 (0.31/0.00/4.77)            |         118.9 |
| 1000 |  100 |   100,000 | 100.0% | 100,000 |     1.00 |    0 |        5767/9437 | 5.23 (0.52/0.00/4.67)            |          87.0 |
| 1000 |  300 |   298,495 |  99.5% | 144,500 |     2.07 |    0 |       5767/11534 | 7.72 (0.49/0.00/7.17)            |         125.7 |
| 1000 |  500 |   498,201 |  99.6% | 144,094 |     3.46 |    0 |       6816/18874 | 7.41 (0.51/0.00/6.43)            |         125.0 |
| 1000 | 1000 |   996,564 |  99.7% | 165,755 |     6.01 |    0 |       5767/15729 | 7.96 (0.47/0.00/7.43)            |         143.8 |
| 1000 | 5000 | 4,966,139 |  99.3% | 208,901 |    23.77 |    0 |       6816/27263 | 7.82 (0.47/0.00/6.83)            |         181.5 |
| 2000 |  100 |   198,750 |  99.4% | 182,798 |     1.09 |    0 |      13631/46137 | 6.64 (0.35/0.00/6.24)            |         157.4 |
| 2000 |  300 |   592,717 |  98.8% | 232,620 |     2.55 |    0 |      18874/75497 | 6.82 (0.40/0.00/6.36)            |         191.6 |
| 2000 |  500 |   983,972 |  98.4% | 224,346 |     4.39 |    0 |      23069/75497 | 4.51 (0.35/0.00/4.07)            |         181.8 |
| 2000 | 1000 | 1,959,134 |  98.0% | 230,989 |     8.48 |    0 |      18874/75497 | 5.87 (0.34/0.00/5.47)            |         191.7 |
| 2000 | 5000 | 9,573,986 |  95.7% | 374,226 |    25.58 |    0 |     23069/109052 | 5.68 (0.60/0.05/4.70)            |         297.3 |

_P=10 prefix-scoped post-P1 decision broadcast (`batchLinger = 2ms`, HOT/COOL 50/50, 1 emitter):_

|    N |     M |   Deliv/s | Deliv% | Outer/s | AvgBatch | Drop | Lat p50/p99 (us) | W-CPU cores (fanout/drain/netty) | W-Alloc MiB/s |
| ---: | ----: | --------: | -----: | ------: | -------: | ---: | ---------------: | -------------------------------- | ------------: |
|  500 |   100 |     5,000 |  10.0% |   5,000 |     1.00 |    0 |        3408/4719 | 0.58 (0.05/0.00/0.35)            |           4.7 |
|  500 |   300 |    14,993 |  10.0% |  14,668 |     1.02 |    0 |        2884/4719 | 1.12 (0.21/0.00/0.84)            |          13.3 |
|  500 |   500 |    24,963 |  10.0% |  22,964 |     1.09 |    0 |        2884/3932 | 1.83 (0.22/0.00/1.41)            |          20.8 |
|  500 |  1000 |    49,950 |  10.0% |  40,180 |     1.24 |    0 |        2884/3932 | 2.93 (0.36/0.00/2.51)            |          36.2 |
|  500 |  5000 |   249,675 |  10.0% |  97,976 |     2.55 |    0 |        2884/4719 | 5.55 (0.58/0.00/4.45)            |          87.9 |
|  500 | 10000 |   499,150 |  10.0% | 119,715 |     4.17 |    0 |        2884/5767 | 7.32 (0.69/0.00/6.24)            |         107.9 |
| 1000 |   100 |     9,920 |   9.9% |   9,073 |     1.09 |    0 |      15729/18874 | 0.87 (0.12/0.00/0.73)            |           8.1 |
| 1000 |   300 |    29,736 |   9.9% |  19,423 |     1.53 |    0 |      15729/18874 | 1.90 (0.13/0.00/1.70)            |          17.2 |
| 1000 |   500 |    49,627 |   9.9% |  25,933 |     1.91 |    0 |      15729/18874 | 2.11 (0.12/0.00/1.93)            |          23.0 |
| 1000 |  1000 |    98,918 |   9.9% |  36,365 |     2.72 |    0 |      15729/23069 | 1.55 (0.15/0.00/1.37)            |          32.2 |
| 1000 |  5000 |   497,450 |   9.9% |  71,150 |     6.99 |    0 |      11534/18874 | 4.57 (0.20/0.00/3.65)            |          63.3 |
| 1000 | 10000 |   996,289 |  10.0% |  66,026 |    15.09 |    0 |      11534/18874 | 3.64 (0.13/0.00/2.78)            |          59.9 |
| 2000 |   100 |    19,890 |   9.9% |  18,191 |     1.09 |    0 |      15729/18874 | 1.46 (0.18/0.00/1.23)            |          16.0 |
| 2000 |   300 |    59,581 |   9.9% |  40,319 |     1.48 |    0 |      18874/23069 | 1.77 (0.17/0.00/1.58)            |          35.3 |
| 2000 |   500 |    99,180 |   9.9% |  51,777 |     1.92 |    0 |      18874/23069 | 2.21 (0.12/0.00/2.01)            |          45.4 |
| 2000 |  1000 |   198,147 |   9.9% |  66,724 |     2.97 |    0 |      18874/23069 | 2.40 (0.05/0.00/2.30)            |          58.5 |
| 2000 |  5000 |   990,255 |   9.9% | 128,836 |     7.69 |    0 |      13631/27263 | 6.34 (0.26/0.00/5.45)            |         113.3 |
| 2000 | 10000 | 1,985,800 |   9.9% | 130,400 |    15.23 |    0 |      15729/31457 | 6.14 (0.22/0.00/5.07)            |         115.8 |

- **What changed versus P0:** at the `N=1000, M=5000` workload, `Outer/s` fell from `495,072` to
  `208,901`, `AvgBatch` rose from `10.04` to `23.77`, `Drop` fell to `0` (P0 had `27,881` tail
  frames) and `W-Alloc` halved from `397.3` to `181.5 MiB/s`; `N=500, M=500` dropped from `9.12`
  cores and `19 ms` p99 to `3.86` cores and `9.4 ms` p99 at the same `N, M`. With real `P=10`
  prefix subscriptions, `N=1000, M=10000` now delivers `996k` intended events/s at `3.64` cores and
  `0` drops (P0 wildcard needed `8.39` cores for `6.87M` deliveries with `4,746,631` drops).
- **Linger sweep (`0ms` / `1ms` / `2ms` / `5ms`), decision broadcast, `N=1000`, p99 in microseconds:**

  | Linger | Mode        |     M |   Deliv/s | AvgBatch | Drop | p99 (us) | W-CPU cores | W-Alloc MiB/s |
  | -----: | ----------- | ----: | --------: | -------: | ---: | -------: | ----------: | ------------: |
  |    0ms | wildcard    |   300 |   298,653 |     1.37 |    0 |    37749 |        5.45 |         186.4 |
  |    0ms | wildcard    |   500 |   498,149 |     1.84 |    0 |    23069 |        5.08 |         225.1 |
  |    0ms | wildcard    |  5000 | 4,924,034 |     5.56 | 5792 |   251658 |        5.16 |         660.7 |
  |    1ms | wildcard    |   300 |   298,793 |     1.78 |    0 |    37749 |        4.87 |         149.6 |
  |    1ms | wildcard    |   500 |   498,095 |     3.08 |    0 |    37749 |        7.46 |         145.6 |
  |    1ms | wildcard    |  5000 | 4,965,374 |    23.15 |    0 |   109052 |        7.84 |         185.1 |
  |    2ms | wildcard    |   300 |   299,333 |     1.77 |    0 |    18874 |        8.01 |         146.9 |
  |    2ms | wildcard    |   500 |   498,479 |     3.13 |    0 |    18874 |        7.89 |         138.6 |
  |    2ms | wildcard    |  5000 | 4,971,897 |    23.78 |    0 |   109052 |        8.08 |         181.9 |
  |    5ms | wildcard    |   300 |   299,211 |     2.81 |    0 |    31457 |        5.83 |          95.3 |
  |    5ms | wildcard    |   500 |   498,572 |     4.20 |    0 |    37749 |        6.68 |         106.3 |
  |    5ms | wildcard    |  5000 | 4,986,711 |    30.06 |    0 |    37749 |        7.59 |         150.6 |
  |    0ms | prefix P=10 |  5000 |   494,954 |     2.02 |    0 |    62915 |        8.08 |         206.2 |
  |    0ms | prefix P=10 | 10000 |   992,582 |     3.74 |    0 |    92275 |        7.60 |         222.4 |
  |    1ms | prefix P=10 |  5000 |   498,807 |     3.22 |    0 |    37749 |        8.03 |         135.9 |
  |    1ms | prefix P=10 | 10000 |   996,869 |     5.32 |    0 |    27263 |        8.39 |         165.0 |
  |    2ms | prefix P=10 |  5000 |   497,967 |     3.52 |    0 |    31457 |        7.65 |         124.3 |
  |    2ms | prefix P=10 | 10000 |   996,606 |     6.57 |    0 |    23069 |        7.41 |         134.3 |
  |    5ms | prefix P=10 |  5000 |   498,304 |     4.49 |    0 |    13631 |        6.94 |          98.4 |
  |    5ms | prefix P=10 | 10000 |   996,300 |     8.12 |    0 |    13631 |        6.85 |         109.6 |

  `0ms` loses coalescing (`AvgBatch 5.56`, `5,792` drops and `660.7 MiB/s` allocation at
  `N=1000, M=5000`); `1ms` captures most of the batching with an occasional drop at 5000; `2ms`
  matches `1ms` throughput/alloc with lower p99 on the wildcard knees and `0` drops; `5ms` trims a
  further ~7-10% CPU/alloc in the prefix runs but raises the wildcard p99 from `18.9ms` to `37.7ms`
  at `N=1000, M=500`. The `2ms` default is confirmed: it keeps the coalescing win without the
  latency floor of `5ms`.

**Fan-out and App pools are sized for concurrent drains.** `GrpcWorkerServer.DRAIN_THREADS_MAX`
rose from 4 to 16 and the Worker owns a dedicated `zeta-grpc-fanout` pool (shut down in `close()`
after the bounded drain). `GrpcAppLinks` raises the `zeta-grpc-app` pool ceiling from 4 to 8
(`Math.max(2, Math.min(8, ...))`). `TransportProperties` corrects its `max-frame-size` validation
message to the `64MB` codec ceiling, and `GrpcTransport.send` drops a duplicate `isReady()` check
before its lock. Owner: `GrpcWorkerServer`, `GrpcAppLinks`, `TransportProperties`, `GrpcTransport`.

**The fan-out takes no tenant argument.** `TenantGate` refuses a foreign tenant or pool group at
`startCall` on both streams via call metadata (`x-zeta-app-name-bin`, `x-zeta-group-bin`), so a
per-frame tenant comparison could only ever answer "yes". `FrameSender` exposes routing-aware
methods (`send`, `sendKey`, `sendPrefix`, `sendAll`, `hasSubscriberFor`), and the tenant and group
checks live solely at `TenantGate.interceptCall`. Owner: `GrpcWorkerServer`, `TenantGate`,
`FrameSender`.

**A shutdown refuses sessions under the index lock, then completes them — and ends the uplinks
too.** `GrpcWorkerServer.close()` stops accepting new streams before it completes the live
downlinks, and `SessionRegistry.closeAll()` sets the refusal flag and empties the index under
`registryLock`, so a downlink accepted in between finds the flag set and completes itself. The order
that completed the sessions first and only then stopped the server left a session registered in
between that nobody completed: `awaitTermination` ran its full five seconds on every shutdown and
then killed the server. Registration also counts through `Session.markRegistered()` (and refusal through
`Session.suppressClose()`) while `registryLock` stays held through publication and
`opened.incrementAndGet()`, encapsulating each `Session`, `SubscriptionBucket`, and `DeliveryShard` monitor on its owning
class so a cancel that lands before the publish is counted as neither opened nor
closed, and cannot leave a closed session in the index with no live stream behind it. Completing the
downlinks is not enough on its own: a peer closes its uplink when it observes the downlink ending,
and an App behind a partition or frozen mid-callback never observes anything, so the endpoint closes
every live uplink it tracks as well. Without that, one half-open App held the whole server to its
termination deadline on every shutdown — a deploy that waits five seconds to exit for a peer that is
already gone. Owner: `GrpcWorkerServer`, `SessionRegistry`.

**Ending an uplink is one lock and one terminal write.** Admission to `uplink()` shares
`uplinkLock` with the close sweep, so a stream that arrives as the sweep begins is either registered
into the swept set or refused before it is granted a single frame — never registered afterwards,
where nothing would close it and `awaitTermination` would run its full five seconds. The sweep sets
`uplinksClosed`, copies and clears the set under the lock, then ends each call outside it, so the
lock never spans a call into gRPC. Every terminal write passes the call's own `finished`
compare-and-set: the peer half-closing its stream runs `onCompleted` on a callback thread while the
shutdown thread may be ending the same call, and a `ServerCallStreamObserver` is not thread-safe — an
`Ack` followed by `onCompleted` beside an `onError(UNAVAILABLE)` is a protocol violation, not a
duplicate. Owner: `GrpcWorkerServer.uplink`, `GrpcWorkerServer.closeUplinks`,
`GrpcWorkerServer.UplinkCall`.

**Wire encoders size once and hand over the buffer.** `WireCodec` estimated report frames from a
per-entry 16-byte guess and char counts, so realistic keys overflowed the initial buffer — growing
the buffer copied the prefix, and `toByteArray()` copied the whole frame again — while the encoder
discarded the writer immediately. Each encoder now sums the exact UTF-8 and varint sizes into the
initial capacity and takes ownership of the buffer through `ByteWriter.takeBytes()`, so an
exactly-sized frame is encoded without a growth or final full-frame copy; `toByteArray()` remains
for callers that need a detached copy. Each varint write reserves only the width its value encodes
to rather than the five- or ten-byte maximum, so a frame whose trailing count or key is short still
reaches `takeBytes()` at the exact capacity instead of growing the buffer, copying the prefix and
then trimming-copying the frame a second time. The ASCII single-pass fast path in `ByteWriter`
covers keys shorter than `16384 - lengthBias` characters (previously under 128), writing the bytes
directly from the `String` into the destination buffer with a one- or two-byte length varint, so a
long ASCII key no longer pays a full `utf8Length` scan before encoding. Owner: `WireCodec`,
`ByteWriter`.

**The Worker relays a sync frame via `WireCodec.peekSyncRoute` without decoding batch entries.**
`WorkerAutoConfiguration`'s `TAG_SYNC` handler calls `WireCodec.peekSyncRoute(frame, peerInstanceId)`
directly against `runtime.sessions()` (skipping a redundant tenant map lookup per frame): it checks
`originInstance` zero-alloc for ASCII metadata ids, validates batch entry `count` up front (so a
truncated `SYNC_BATCH` fails before fan-out instead of failing inside every App's decoder), and
returns `SyncRoute(originInstance, RouteKind { ALL, KEY, PREFIX }, target)` so the Worker routes
single-key updates via `sendKey`, `INVALIDATE_PREFIX` and LCP-tagged batches via `sendPrefix`, and
`INVALIDATE_ALL` / null-LCP batches via `sendAll` without decoding individual batch entries or
`appName`. Owner: `WorkerAutoConfiguration`, `WireCodec`.

**start() is idempotent, and a failed bind leaves nothing behind.** A second `start()` on the same
endpoint overwrote `server` and leaked the first server with both of its pools; a bind that threw
left `accepting` true and the executor fields pointing at pools it had already shut down, so the
next callback ran against a half-built endpoint. A started endpoint now returns, and a failed bind
resets the flag and both fields before the exception leaves. Owner: `GrpcWorkerServer.start`.

**Handlers are registered before start(), and stopAccepting() survives a later start().** The
handler slots are a plain array published to call threads by the server start; a registration that
landed after start could stay invisible or silently replace a live handler, and a duplicate tag hid
the wiring error until a frame was dropped. `on`/`onSessionOpened` now freeze under the lifecycle
lock once start begins and reject a duplicate plane tag. `stopAccepting()` called before `start()`
used to be undone by `start()` setting `accepting = true`; the stopped flag is now retained so a
later start cannot open the admission gate again. A half-close terminal write is guarded like the
close sweep, so a peer cancellation between the CAS and the Ack cannot escape as an INTERNAL on the
callback thread, and a short Ack is rejected as a malformed 4-byte payload instead of an
`ArrayIndexOutOfBoundsException` with dead trailing-byte code behind it. Owner:
`GrpcWorkerServer.on`, `GrpcWorkerServer.onSessionOpened`, `GrpcWorkerServer.stopAccepting`,
`TransportMethods.AckMarshaller`.

### Discovery, reconnects and wire bounds

**The reconnect backoff keeps jitter at its ceiling.** `backoff(attempt)` caps the exponential
ceiling at `MAX_BACKOFF_MS` (10 s) and then applies uniform jitter in `[ceiling / 2, ceiling]`
(`[5s, 10s]` at the cap), preventing two concrete failures: uncapped jitter overshooting the 10 s
ceiling up to 15 s (previous shape #1), and clamping `[base, 1.5 * base]` to `MAX_BACKOFF_MS` once
`base >= MAX_BACKOFF_MS` collapsing every repeated retry to an identical deterministic `10s`
reconnect thundering herd across Apps when a Worker restarts (previous shape #2). The DNS failure
flag resets before the empty-record return, so a successful lookup with no records (a cold start or
a scale-to-zero Service) ends the outage and the next real failure can log its one WARN again.
Owner: `GrpcTransport.backoff`, `DnsWorkerDiscovery.resolve`.

**DNS search-domain expansion, `ndots`, and configured default port across `zeta.workers`.**
Requiring a full `zeta-worker.<ns>.svc.cluster.local` FQDN in Kubernetes duplicated namespace
knowledge across App configs and failed when headless services lacked SRV records, while hardcoding
`9090` silently dialed the wrong port whenever `zeta.transport.port` was overridden.
`ZetaGrpcTransportAutoConfiguration` passes the configured `zeta.transport.port` (default `9090`)
as the default port to `FixedWorkerDiscovery`, `DnsWorkerDiscovery`, and
`DiscoveryClientWorkerDiscovery`. For `dns://<service>[?port=<name>]`, `DnsWorkerDiscovery` parses
both `search`/`domain` and `options ndots:N` (default `1`, clamped to `[0, 15]`) from
`/etc/resolv.conf`: names with fewer than `ndots` dots try search-domain suffixes first and still
keep the bare `<service>` last (so un-rooted external FQDNs still resolve under Kubernetes
`ndots:5`), while names with `>= ndots` dots try the bare name first, falling back to A/AAAA records
on the configured default port when SRV is absent. Failure prevented: cold-start discovery deadlock
when SRV records are omitted, `ndots` differs from `1`, namespace names change, or
`zeta.transport.port` overrides `9090`. Owner: `DnsWorkerDiscovery`, `FixedWorkerDiscovery`,
`DiscoveryClientWorkerDiscovery`, `ZetaGrpcTransportAutoConfiguration`.

**`GrpcAppLinks` state machine and lock-free `onNodeRemoved`.** Holding the link registry lock
while notifying removal callbacks risked deadlocks against health/ring listeners re-entering link
queries. `GrpcAppLinks` tracks connection lifecycle through an explicit state machine and emits
`onNodeRemoved` lock-free outside state transitions; its constructor shuts down any owned
`scheduler` and closes `ownedTls` if executor initialization throws, preventing leaked threads or
file watchers on partial construction. Failure prevented: shutdown/reconnect deadlock
between transport links and `ClusterHealth`, and leaked resources on failed startup. Owner:
`GrpcAppLinks`.

**Decoupled Worker `permitKeepAlive` ceiling (`min(7.5s, 3/4 * keepAlive)`).** Requiring identical
`keep-alive-time` values on both App and Worker caused `GOAWAY too_many_pings` storms during rolling
updates or independent tuning. The Worker clamps `permitKeepAlive` to `min(7.5s, 3/4 * keepAlive)` so
default App pings never trip the server guard even when values differ. Failure prevented: reconnect
storms from `too_many_pings` disconnects. Owner: `GrpcWorkerServer`.

**Dual-active token rotation (`auth-tokens`) and zero-downtime TLS/mTLS rotation (`ReloadableTls`).**
Exposing plaintext, unauthenticated gRPC streams allowed any pod reaching port `9090` to inject
reports or spoof decisions, while single-token equality and startup-only PEM loading forced
coordinated restarts and caused outages whenever a secret or cert rotated.
`zeta.transport.auth-tokens` (`List<String>`, default `[]`, no null/blank entries) carries ordered
shared secrets: Apps send `primaryAuthToken()` (the first entry) on every call via a dynamic
per-call interceptor, and Workers validate token lists fail-closed via
`TransportProperties.requireNormalizedAuthTokens` (rejecting null/blank entries everywhere,
including `WorkerProperties.isTenantsValid()`, `GrpcWorkerServer` constructors, and
`updateAuthTokens`, instead of stripping blanks to `List.of()` which previously failed open and
disabled auth). Verification scans every entry using a non-short-circuiting constant-time
`MessageDigest.isEqual` loop in `GrpcWorkerServer.verifyAuthToken` (rejecting missing/mismatched
tokens with `UNAUTHENTICATED`), and `GrpcWorkerServer.updateAuthTokens` swaps accepted tokens
atomically without disconnecting existing streams. For TLS/mTLS, `ReloadableTls` configures a single
`SslContext` with `GrpcSslContexts.configure(..., SslProvider.JDK)` backed by a generation-tagged
`DelegatingKeyManager` (retaining current and previous generation prefixes so concurrent handshakes
cannot pair Cert A with Key B) and a `DelegatingTrustManager` so both leaf certs and mTLS client CA
roots rotate live for new handshakes while existing HTTP/2 streams stay alive; `requiresClientAuth()`
checks `server && trustManager != null` so client TLS contexts carrying a custom trust CA never
report mTLS client-auth enabled. Credentials load either from a Spring Boot `SslBundles` name
(`zeta.transport.tls.bundle`, mutually exclusive with `cert-chain`/`private-key`/`trust-cert`, with a
`reload-on-update` listener) or from direct PEM files watched by `FileWatcher` (parent-directory
`WatchService` handling Kubernetes `..data` symlink swaps, length-delimited SHA-256 fingerprint on a
reused `MessageDigest` reset at the top of every poll, debounce, and fallback polling; corrupt or
partial writes log a warning and retain the last valid credentials). `ReloadableTls.start()` starts
`FileWatcher` before publishing `watcher` and `started`, closing the created watcher if `start()`
throws so a failed start neither leaks the watcher nor poisons retries. Failure prevented: fail-open
authentication when blank tokens are passed, `UNAUTHENTICATED` outages during token rotation, timing
side channels, handshake failures pairing mismatched rotated cert/key generations, leaked or stuck
file-watcher initialization, corrupted digest state after a transient missing file, and expired-cert
restarts. Owner: `TransportProperties`, `GrpcWorkerServer`, `GrpcAppLinks`, `ReloadableTls`,
`FileWatcher`.

**Per-tenant mTLS client certificate identity allowlist (`allowed-client-identities`).** When a
multi-tenant Worker (`zeta.worker.tenants`) shares one mTLS CA across tenants without distinct
per-tenant `auth-tokens`, mutual TLS alone proves only that a peer's certificate was signed by the
shared CA: a client issued a valid certificate for Tenant A can spoof the `x-zeta-app-name-bin`
header to connect to Tenant B's uplink and downlink, injecting forged hot-key reports, receiving
Tenant B's decisions, or relaying cache invalidations into Tenant B. Conversely, configuring an
identity allowlist on a plaintext or server-only TLS Worker — or deploying shared-CA multi-tenant
mTLS with no identity or token separation — would silently fail open or defer misconfiguration until
a runtime handshake failure. `zeta.transport.tls.allowed-client-identities` (and per-tenant
`zeta.worker.tenants.<app>.allowed-client-identities`, inheriting from top-level unless overridden,
with explicit `[]` disabling inheritance) closes both gaps. Pattern syntax and matching live in a
single shared `ClientIdentityMatcher` (`common/transport`): `TransportProperties` delegates bind-time
and single-pass boundary validation (`dns:`, `uri:`, `cn:` case-insensitive qualifiers or unprefixed
SAN values, allowing a leading single-label `*.` DNS wildcard only on `dns:` or unprefixed DNS
entries) to `ClientIdentityMatcher.isValidPattern`, and `GrpcWorkerServer.TenantAccess` validates and
normalizes both `authTokens` and `allowedClientIdentities` once at the boundary. Explicit
`dns:`/`uri:`/`cn:` rules match only their declared fields, while unprefixed entries match
DNS/URI/email/IP SANs (comparing IPv4/IPv6 literals by canonical parsed address bytes without DNS
lookups so compressed IPv6 allowlist entries like `::1` match Java's expanded `0:0:0:0:0:0:0:1` SAN
strings) and apply RFC 6125 Subject CN fallback (`LdapName` over RFC 2253 `X500Principal`) only when
the certificate carries no DNS or URI SANs. `TenantGate.interceptCall` runs `verifyPeerIdentity` at
`startCall` before disabling flow control or granting inbound prefetch, reading the leaf
`X509Certificate` from `Grpc.TRANSPORT_ATTR_SSL_SESSION` and rejecting missing/unverified
certificates with `UNAUTHENTICATED` and unauthorized identities with `PERMISSION_DENIED`. Startup
(`GrpcWorkerServer.openServerTls`) checks `ReloadableTls.requiresClientAuth()` unconditionally (no
test-only bypass seam) and fails fast with `IllegalStateException` if any tenant configures a
non-empty allowlist without mTLS (closing the `ReloadableTls` handle on error);
`WorkerAutoConfiguration.warnUnprotectedMultiTenantMtls` logs a startup `WARN` naming any
multi-tenant mTLS tenant that has neither `allowed-client-identities` nor exclusively unique
`auth-tokens`. Live reloads in `WorkerConfigReloader` apply `identityUpdater` **before** mutating
`RuleResolver` or `auth-tokens` so a rejected allowlist (such as enabling identities on a non-mTLS
Worker) aborts cleanly without leaving rules or tokens half-updated. Failure prevented: cross-tenant
header spoofing under a shared mTLS CA, silent non-mTLS allowlist misconfiguration, compressed IPv6
allowlist mismatches, duplicated parser drift between `TransportProperties` and `GrpcWorkerServer`,
and partial live reloads. Owner: `ClientIdentityMatcher`, `TransportProperties`, `ReloadableTls`,
`GrpcWorkerServer`, `GrpcWorkerServer.TenantAccess`, `GrpcWorkerServer.TenantGate`,
`WorkerAutoConfiguration`, `WorkerConfigReloader`.

**A refused handshake is a WARN, not a silent reconnect loop.** The Worker answers a tenant mismatch
with `PERMISSION_DENIED`, a wire-version mismatch with `UNIMPLEMENTED`, and a frame over its inbound
limit with `RESOURCE_EXHAUSTED`; none is transient. The App logged every stream error at DEBUG, so a
production log showed nothing while the transport rebuilt the stream every ten seconds and no
decision ever arrived — an App that looked connected and served stale values, or two ends whose
`zeta.transport.max-frame-size` disagreed and reset the pair in silence. All three codes now log at WARN
with the status description on both planes, which names the tenant, the service or the limit the
peer refused. Owner: `GrpcTransport`.

**`TenantGate` authenticates tenant, pool group, and instance identity before any prefetch or
allocation.** Wire `v9` drops per-frame `appName`, `AppIsolationFilter`, and `foreignAppDrops`.
Every `UPLINK` and `DOWNLINK` call carries `x-zeta-app-name-bin`, `x-zeta-group-bin`, and
`x-zeta-instance-id-bin` (UTF-8 `-bin` headers so any legal identifier survives the wire, plus
optional `x-zeta-auth` and mTLS client identities). `TenantGate.interceptCall` checks them in
`startCall` and binds `PEER_APP_NAME`, `PEER_GROUP`, and `PEER_INSTANCE_ID` into gRPC `Context`
before the handler disables automatic flow control, grants the prefetch, or opens a session. The
ordering is the point: one prefetch grant deframes up to four frames of `zeta.transport.max-frame-size`
each, so an App pointed at the wrong Worker previously forced it to allocate its whole 32 MiB
prefetch window and then drop every frame in a per-frame tenant check while leaving the stream open
with no status code. Foreign tenants or groups now fail closed with `PERMISSION_DENIED` before
allocating a frame buffer, and blank identities fail with `INVALID_ARGUMENT` because nothing
downstream could address or exclude them. Owner: `GrpcWorkerServer.TenantGate`, `TransportMethods`.

**A session's greeting is queued before the session is reachable.** The heartbeat that teaches a new
session its Worker incarnation is enqueued in the session's control queue _before_ the session is
published to the fan-out index, and its drain starts afterwards. Publishing first left a window in
which a live HOT decision overtook the heartbeat, and the App — which had not recorded that epoch
yet — dropped it as a dead incarnation; worse, when live decisions filled the control queue in that
window the heartbeat itself was dropped, and every snapshot chunk behind it was refused as dead too,
so a reconnecting instance ran with an empty lease table for the rest of the lease. Queuing first
makes the greeting the first frame the peer can possibly receive, and the queue cannot be full at
that instant because no broadcast can see the session yet. Owner: `SessionRegistry.open`,
`GrpcWorkerServer.downlink`.

**A failed connect releases the transport before it throws.** `GrpcTransport.connect` builds the
channel and then opens its streams; a `RuntimeException` from that first `open()` only shut the
channel down and propagated, leaving the reconnect scheduler the constructor had created for a
self-owned link running with no owner — one thread leaked per failed connect on the single-endpoint
API. The catch now calls `beginClose()` first, which stops that scheduler, cancels a half-started
stream pair and shuts the channel down before the forced `shutdownNow()`. Owner: `GrpcTransport`.

**Discovery resolves before the refresh lock is taken.** JNDI's DNS client blocks in
`DatagramSocket.receive()` for the initial timeout plus its retries — seconds at the shipped 2 s
initial timeout with two retries, and the JDK doubles that timeout on each retry — and the refresh
lock is exactly what `close()` takes to detach the live transports. A shutdown that landed during a
resolver outage therefore waited out the resolver before it could close a single stream, which is a
destroy phase that holds the whole context open behind one UDP socket. Resolving first and
re-checking `closed` inside the lock costs one volatile read; the scheduled refresh is
single-threaded, so only one diff is applied at a time either way. Owner: `GrpcAppLinks`,
`DnsWorkerDiscovery`.

**A retired transport is registered under the lock that detaches it.** `refresh()` removes a
connection's transport from the routing map and adds it to `retiring` inside one `refreshLock`
section, and only then
closes it outside the lock. Registering after the unlock left a window in which the transport was in
neither collection, so a `close()` that landed there closed the executor and returned while the
retired channel was still running callbacks — one leaked channel per scale-in, with no thread left
to force it down. The set is a plain `HashSet` guarded by that lock, and `close()` reclaims both
`retiring` and `byNodeId` idempotently through one `AtomicBoolean`, restoring an interrupt only
after every channel and the executor are down: `awaitClose` reports the interrupt instead of
re-asserting it, so one interrupted wait cannot skip the remaining channels. Owner: `GrpcAppLinks`,
`GrpcTransport.awaitClose`.

**An empty topology is retried on its own cadence.** Discovery waited a full `refresh-interval`
between attempts, so an App that started before its first Worker pod existed spent the first thirty
seconds with no cluster connection at all. While `byNodeId` is empty the next refresh is scheduled
at one second and doubles up to the configured interval, and the fixed cadence resumes the moment
one Worker is known: the cold-start blind window shrinks to seconds without asking CoreDNS every
second from then on. The delay travels as an argument of the loop rather than a counter field, so a
manual `refresh()` from another thread shares no state with the scheduler, and doubling stops once
half the interval is reached so an extremely large configured interval cannot overflow the delay
negative and turn the schedule into a zero-delay loop. Owner: `GrpcAppLinks.refreshLoop`.

**The connection map is keyed by the dialed endpoint, and a failed connect removes it in the same
branch.** `connections` records each endpoint's open link; `refresh()` opens only endpoints absent
from it, and a `connect` throw removes the entry before the lock releases so the next refresh
retries instead of treating the endpoint as aligned. A connection's bound node id lives in a
separate map written only by the greeting bind, so detaching the endpoint drops both the routing
entry and the health record; the published snapshot is rebuilt whenever the connection set changed.
Owner: `GrpcAppLinks`.

**An oversize uplink frame is refused by the sender, not by the peer.** Reports, sync and every other
plane share one long-lived uplink, and a batch over the peer's `zeta.transport.max-frame-size` makes the
Worker reset that stream with `RESOURCE_EXHAUSTED`. The App answers a failed half by cancelling its
sibling, so one oversized report also killed the downlink — decisions, heartbeats and sync — and a
high-cardinality burst that keeps producing one rebuilds and loses the pair on every attempt, which
is a connection that never stays up while its keys never report. The client-side limit is not an
alternative: `withMaxOutboundMessageSize` throws from `onNext`, which is the same stream failure. The
transport now compares the frame against the limit before the write, refuses it under the existing
drop contract, and warns once with the size and the property that raises the limit. Owner:
`GrpcTransport`, `GrpcReportSink`.

**A frame is encoded only after the window is open.** `GrpcTransport.isReady()` reads the channel
state and the uplink's flow-control window with no lock, and both the report sink and `send()`
consult it. Under backpressure a batch of up to 128 KiB of keys, counts and UTF-8 strings used to be
encoded in full and only then dropped, and the producer took the write lock to be refused; a report
producer now pays one volatile read and one channel-state read instead, and the encode happens only
for a frame that can go out. Owner: `GrpcTransport`, `GrpcReportSink`.

**A close that cannot be graceful is cancelled, not waited out.** Half-closing the uplink is what
flushes the final sync frames, and it is worth a round trip only when the channel is established.
Closing a transport whose channel never connected used to half-close anyway and then wait out the
whole grace period for a stream that had nowhere to go; the calls are cancelled outright unless the
channel is `READY`, so shutting down a Worker that is already down costs what the cancel costs.
Owner: `GrpcTransport.beginClose`.

**Backoff advances on a failure and resets on a delivered frame.** `open()` returns as soon as the
two calls are started; the connection verdict arrives later on a Netty callback. Resetting the
attempt counter at the end of `open()` therefore made every asynchronous failure look like the first
one: an unreachable Worker was retried at the 250 ms floor forever by every App instead of backing
off to the 10 s ceiling. The counter now advances per scheduled retry and resets only when the
downlink actually delivers a frame. Each attempt also owns a generation: a delayed `onError` or
`onCompleted` from a superseded attempt is ignored, and a failure of either half cancels the sibling
stream, so a half-open pair cannot leak and its late callback cannot displace the healthy pair that
replaced it. Owner: `GrpcTransport`.

**A connect attempt has a ceiling shorter than the reconnect cadence.** Netty's default connect
timeout is thirty seconds — three times this transport's backoff ceiling and three times the
heartbeat window. A Worker pod rescheduled onto a new IP leaves the old address black-holing SYNs,
the channel sits in `CONNECTING` instead of failing, and the resolver is never asked for the new
pod, so the App is away from the cluster thirty times longer than its own reconnect policy assumes.
The attempt is capped at five seconds, which puts a dead address into `TRANSIENT_FAILURE` — where
the retry calls `resetConnectBackoff()` and re-resolves — within one backoff period. Owner:
`GrpcTransport`.

**`ByteReader` bounds-checks every read so malformed frames throw only `IllegalArgumentException`.**
Every primitive, varint, varlong, and string read in `ByteReader` checks remaining length before
advancing the cursor, throwing `IllegalArgumentException` on truncation, invalid varint/length
prefixes, or trailing bytes on fixed- and count-driven frames (`ensureFullyRead`). Previous shape:
reads ran unchecked past declared fields and relied on raw JVM `ArrayIndexOutOfBoundsException` to
fail truncated payloads. Unified `IllegalArgumentException` validation prevents raw index exceptions
from leaking past transport guards or hiding real decoder bugs, stops bogus string lengths from
misaligning subsequent fields, and rejects trailing-byte frames instead of importing a prefix.
`WireCodecFuzzTest` pins this exact boundary contract: arbitrary fuzzed byte arrays may throw only
`IllegalArgumentException` on structural/truncation errors, while semantic gates (`ReportGate`
rejection, self-origin `decodeSync`) return `null` cleanly and valid structured round-trips match
field-for-field. Owner: `ByteReader`, `WireCodec`, `WireCodecFuzzTest`.

**Inbound is pulled in a bounded batch, not one frame at a time.** The Worker disables automatic
inbound flow control and requests four messages up front, then two more after each pair consumed.
With auto flow control the gRPC executor drains the HTTP/2 window at network speed and queues the
work; a per-frame `request(1)` avoided that backlog but paid a deframer hand-off for every tiny sync
frame. Refilling at half the window is what keeps the deframer fed: waiting for the fourth message
before asking for more left it idle while the handler ran, so every window paid one
`request → deframe → dispatch` bubble. Four is still the memory bound — the outstanding count never
exceeds the prefetch, because a refill only replaces what was consumed — so the worst case is four
frames times `zeta.transport.max-frame-size` (32 MiB at the 8 MiB default) per session, independent of
the HTTP/2 window. Owner: `GrpcWorkerServer`, `TransportTuning`.

**A slow peer's backlog drains on its own pool.** The endpoint used one `zeta-grpc-worker` pool for
four different workloads: report detection, the sync fan-out, the drain of a session that is behind,
and the handshake callbacks. A session drain blocks on the peer's flow control, so a single App that
stopped reading could hold one of those threads for as long as the peer stayed stalled — and every
session's reports needed the pool the drain was parked on. The backlog now drains on
`zeta-grpc-drain`, sized to the number of sessions that can be behind at once, while the callback
pool keeps dispatching frames. `TAG_SYNC` stays on the callback thread on purpose: the uplink's
prefetch is what bounds inbound memory, and handing the relay to an unbounded pool would break that
backpressure for a frame that only needs a fan-out. Owner: `GrpcWorkerServer`,
`SessionRegistry.Session.drain`.

**Keep-alive is one interval with a derived permit.** gRPC's server limiter accepts a ping only when
it arrives at least `permitKeepAliveTime` after the previous one and answers the third violation with
`GOAWAY too_many_pings`; a permit equal to the client's interval can therefore reject a ping that
merely arrives early, because the client measures from its last read while the server measures from
its own receipt. The permit is derived as three quarters of `keep-alive-time`, so the documented
30 s ping is always acceptable while a peer pinging far faster than this deployment declares is
still refused. Both ends read the same interval, and the ping is what tears down a half-open
connection after a partition instead of letting decisions disappear into it. Owner:
`TransportTuning`, `GrpcWorkerServer`, `GrpcTransport`.

**Every count-driven wire array is bounded before it is allocated.** `ReportMessage.MAX_ENTRIES`
caps a report frame; a report admits at most `remaining/2` entries, a sync batch at most
`remaining/9`; a decision, heartbeat and single sync operation reject trailing bytes; a heartbeat
with a negative epoch is dropped; and a nullable string with a negative encoded length is rejected
instead of subtracting into a negative length. `DefaultKeyReporter` splits a large shard at the same
cap, handing a fitting shard's arrays over without a copy. The failure this closes: a frame could
declare two billion entries, and the decoder allocated two arrays of that size before reading a
single byte of payload — one 20-byte frame was an OOM. A trailing-byte frame was silently truncated
into a plausible message instead of rejected. Owner: `WireCodec`, `ByteReader`, `ReportMessage`,
`DefaultKeyReporter.enqueueShards`.

**Worker pool `zeta.group` enforces fail-closed physical isolation.** `zeta.group` (default
`"default"`, regex `^[A-Za-z0-9_-]+$`, on shared `ZetaAppProperties`) partitions physical Worker
pools orthogonally to `zeta.app-name` tenant isolation. Without a handshake pool check, a
misconfigured DNS name, static address, or custom `WorkerDiscovery` pointing an App at another pool
silently mixes load or splits a key's counts across disjoint Worker rings. Every `UPLINK` and
`DOWNLINK` call carries `x-zeta-group-bin`; `TenantGate.interceptCall` rejects mismatches with
`PERMISSION_DENIED` (`"this Worker serves group '<expected>', not '<actual>'"`) and missing/blank
headers with `INVALID_ARGUMENT` before prefetch or session open. `DiscoveryClientWorkerDiscovery`
supports `?group=<name>&group-meta=<key>` (default `zeta.group`; `"default"` matches missing/blank
or `"default"` while non-default requires exact match, `.trim()`-validated, rejecting blank/duplicate
params or conflict with `zeta.group`). Owner: `ZetaAppProperties`, `TransportMethods`,
`GrpcWorkerServer.TenantGate`, `DiscoveryClientWorkerDiscovery`.

**Durable `TAG_SUBSCRIBE` escalation via `ClientResponseObserver`.** A one-shot send-and-forget
escalation on `UPLINK` silently returns `false` when `!uplink.isReady()` or `!isChannelReady()`,
leaving an `AUTO`-mode App reporting `escalated=true` while the Worker keeps it permanently narrow
until disconnect. `GrpcTransport` switches `uplinkObserver` to `ClientResponseObserver<WireFrame,
Ack>`, registering `reqStream.setOnReadyHandler(() -> syncSubscription(current))` in `beforeStart`.
Under `uplinkLock`, `GrpcTransport` tracks `syncedSub` (initially sent in the `DOWNLINK` request)
and `downlinkConfirmed` (set on the first downlink frame of the current generation).
`syncSubscription()` — invoked from `GrpcAppLinks.updateSubscription`, first downlink frame, and
`onReadyHandler` — sends `encodeSubscribe(desired, true)` iff `!closed && downlinkConfirmed &&
!desired.equals(syncedSub) && uplink != null && uplink.isReady() && isChannelReady()`, advancing
`syncedSub = desired`; otherwise it leaves state dirty for automatic retry on `onReady` or full
replacement on reconnect `DOWNLINK`. Owner: `GrpcTransport`, `GrpcAppLinks`, `SubscriptionTracker`.

**The Worker's stream endpoint starts last and stops behind a readiness drain phase.**
`WorkerGracefulShutdown` (`SmartLifecycle` at `Integer.MAX_VALUE`) stops first, publishing
`ReadinessState.REFUSING_TRAFFIC` via `AvailabilityChangeEvent` and waiting
`zeta.worker.shutdown-drain-delay` (default `0s`; `3s` with `preStop: sleep 5` in
`worker/kubernetes.yaml`). Shutdown then proceeds `WorkerScheduling` (`MAX_VALUE - 2`) →
`grpcServerLifecycle` (`MAX_VALUE - 5`) → `CoolingScheduler` (`MAX_VALUE - 10`) →
`DecisionDispatcher` (`MAX_VALUE - 20`) → `WorkerConfigReloader` (`MAX_VALUE - 30`).
On shutdown, `grpcServerLifecycle.stop()` calls only `server.stopAccepting()`, stopping new uplinks
while keeping live downlinks open so `CoolingScheduler` and `DecisionDispatcher` can finish draining
queued COOL/HOT decisions; the `GrpcWorkerServer` bean `destroyMethod` (`close()`) then closes the
live sessions and server last. The server assigns its call executor before publishing the started
server, guards `start`/`close` with one lock and an idempotent flag, and restores an interrupt only
after both waits. The failure this closes: dropped handshakes and failed mid-flight RPCs during the
CoreDNS / EndpointSlice removal window when a terminating pod closed its gRPC listener before load
balancers stopped routing to it, plus binding before the funnel existed (dropping early frames),
tearing down downlinks before the funnel drained (dropping in-flight COOLs), and double-`close()`
shutting down the executor under a live server. Owner: `WorkerGracefulShutdown`,
`WorkerAutoConfiguration`, `GrpcWorkerServer`.

**A session completes its stream outside its own monitor.** `Session.finishClose` runs
`observer.onCompleted()` and the deregistration hook after the session lock is released, and
`pendingBytes` is a `long`. The failure this closes: `onCompleted` can synchronously reach a cancel
handler that re-enters the registry's bin lock while a broadcast holding that bin lock waits for the
session monitor — an AB-BA deadlock that froze one tenant's fan-out. A byte budget summed in an
`int` could overflow into a negative capacity at extreme settings and make every sync frame look
too large. Owner: `SessionRegistry.Session`.

**Decode validation precedes allocation and accounting.** `decodeHotSnapshot` used to allocate and
decode up to 100 000 entries before checking `workerId`, `epoch`, `fenceVersion` and `chunkIndex`,
and `decodeReport` passed `size` to `ReportGate.accept` before checking its byte budget — with
Worker detection off, one malformed 30-byte frame could inflate the size metric toward
`Integer.MAX_VALUE` and let an absent payload drive allocation. Both checks now run before the first
entry is read. Owner: `WireCodec.decodeHotSnapshot`, `WireCodec.decodeReport`.

## Topology

**Consistent hashing with a 64-bit-mixed key hash and a 64-bit node seed.** Keys are hashed by
64-bit FNV-1a over the full string avalanched by `Hashes.mix64` and folded to 32 bits via
`Long.hashCode(Hashes.mix64(key))` (allocation-free, closing `String.hashCode` collision attacks
such as `"Aa"`/`"BB"` or patterned IDs pinning to one Worker), with 500 virtual nodes per Worker
(non-positive counts are rejected in the constructor so an empty ring cannot silently route nothing)
and one Worker per key. The ring is rebuilt — never patched — from heartbeats, publishing a fresh
`(hashes, nodes)` snapshot through one `AtomicReference` (binary-searched by readers, walking at most
one full cycle for a live node); a dead Worker's keys re-hash to the survivors with no rebalancing
protocol. The build mixes the node
identity and vnode index directly — no per-vnode String, TreeMap entry or boxed Integer — packs
`(hash, nodeIdx)` into one `long[]`, sorts once, and keeps the first entry of each equal-hash run
while splitting into the published `int[]`. The physical-node seed is a 64-bit FNV-1a hash of the
full ID avalanched by `fmix64`, advanced with a golden-ratio stride; the previous shape used one
32-bit `String.hashCode` value XORed with `mix32(i)`, so two IDs that collided in the 32-bit
polynomial hash shared every virtual position and one node was erased by the collision dedup, while
an ID whose hash equaled `mix32(i)` produced the fixed `mix32(0)` position for every such node. The
lower node index still wins a residual 32-bit position collision, so the winner is deterministic
across instances and a node's virtual positions never move when another node joins or leaves: the
sort is the dedup, with no open-addressing set and no re-salting. The residual is a fixed ≈0.2%
ordering skew at that position, no correctness impact. The ring position stays 32-bit: it is on the
routing hot path, where MD5/SHA-256 would cost an order of magnitude more.

**Routing reuses the health-view liveness judgment.** `reconcile(HealthView)` (and
`rebuildIfPossible`) reconciles the ring against the health view's routable Workers and returns the
unchanged published `RingSnapshot` on a lock-free, allocation-free fast path when membership and
warming flags did not move: `matchesRoutableTopology` compares the records against the snapshot's
own node list in one walk instead of materialising a `HashSet` per call only to discard it after one
`equals`. Only a real change takes the rebuild monitor, and the topology is re-read there — never
reused from the fast-path probe — so a caller that waited cannot publish or return a snapshot
sampled before another writer's newer rebuild. `locateNode(key, healthView)` samples the monotonic
clock once per call and probes each physical node by ID against that instant instead of sampling per
hop. `RingSnapshot.resolveOwner` unifies the primary walk across `locatePrimary`,
`locateNode(HealthView)`, and `isOwner`, tracking already-probed nodes in a zero-allocation stack
`long visitedMask` when `nodes.length <= 64` (falling back to a `long[]` bitmap above 64) so each
distinct node is probed at most once regardless of cluster size. The reporter starts on the
snapshot's primary target and never re-probes liveness for the common case; a node dying after the
reconcile still receives the batch, and the consumer discards it through the incarnation check. If a
concurrent rebuild between admission and routing moves the key to a node whose epoch was not
captured, the reporter falls back to the admitted-target walk (`routePrimaryFallback`) to keep
counts on a captured node; only a key with no captured node left is dropped as unroutable. Owner:
`ConsistentHashRing`, `ConsistentHashRing.RingSnapshot`, `ClusterHealth`, `DefaultKeyReporter`.

**Unified `/actuator/zeta` reconciles before listing when a health view is wired.** `/actuator/zeta?key=` calls
`rebuildIfPossible` on every read when the endpoint has a health view. The reporter tide is the
routing rebuild, but an operator asking for topology must not see a Worker that died since the last
flush; the endpoint is the observability path and owns the refresh that makes its answer current.
Without a wired view it reports the current published snapshot without rebuilding: an empty
liveness set would empty a ring the endpoint does not own. Owner: `ZetaEndpoint`.

**One freshness judgment.** The ring, the health gate and Decision Validity all use
`!stale && heartbeat < effectiveTimeout` — the configured static window (default 10 s), or the
per-Worker adaptive estimate once warmed up. Using different judgments would create windows where
reports route to a new owner while L1 still trusts the old one.

**Graceful degradation is per Worker incarnation.** Cluster leases authorize actions only while
their Worker incarnation is current (`HealthView.isCurrentIncarnation(workerId, epoch)`): a dead or
restarted Worker's leases stop authorizing prewarm and cluster-only `KeepWarm` while local
TopK-driven `KeepWarm` continues, and the reporter keeps accepting counts while its bounded queue
applies backpressure. Recovery is automatic on the next valid heartbeat and lease. `isClusterHealthy()`
is an operational health indicator (`zeta.cluster.healthy` / `cluster.health`), not the lease guard.
Owner: `ConsistentHashRing`, `HealthView`, `HeatDirectory`.

## Heartbeat and health

**Epoch is node-local and file-persisted.** A per-Worker restart counter persisted to
`zeta.worker.epoch-file` (default `${java.io.tmpdir}/zeta-epoch-<workerId>`), so a restarted
Worker always has a higher epoch than its previous incarnation. The read-modify-write runs under an
OS file lock as well as the in-JVM monitor: during a rolling update two Pods briefly share the same
`hostPath`, and without the lock both read the same previous value and mint the same epoch — after
which each incarnation's decisions look like the other's and are silently skipped. A lock the
platform cannot provide, or one this JVM already holds through another channel
(`OverlappingFileLockException`, e.g. a DevTools reload or a second context), degrades to the
in-JVM monitor with a WARN: the monitor already serializes this class's own calls. The lock lives
on a stable sidecar `.lock` file, not on the epoch file: the epoch file is replaced by rename, so a
lock on its old inode would not serialize a process that opens the new one. Never compare epochs
across Workers. The file is machine-owned state: exactly one binary `long` (8 bytes), no text, no
comments, no parser. A file whose size is not exactly 8 bytes reads as absent and is replaced on
the next start, so a text-format leftover still yields a strictly increasing epoch from
`max(previous + 1, wall-clock floor)`. The floor is re-sampled after the OS lock, so time spent
waiting for another incarnation cannot mint an epoch below the clock, and a corrupt
`Long.MAX_VALUE` saturates instead of wrapping back to the floor. The write-failure fallback floors
at the value it just tried to write (`max(previous + 1, wall clock)`), so a clock that stepped
backwards cannot mint an epoch at or below its predecessor when the replacement file cannot be
written. Owner: `WorkerEpochStore`.

**The failure this closes (torn eight-byte overwrite).** The old write happened at offset zero of
the existing file and truncated to eight bytes. A crash in the middle could leave the file at
exactly eight bytes containing a mix of the old and new values, so the size check could not see the
damage and the next start read a corrupted epoch. The replacement is now a same-directory temporary
file, forced to disk and renamed over the target, so a crash leaves either the complete old value
or the complete new one. Each `channel.write(buffer)` call rejects a `<= 0` return with an
`IOException` so a non-progressing channel cannot spin indefinitely inside
`while (buffer.hasRemaining())`. Owner: `WorkerEpochStore.writeEpoch`.

**The epoch file is not replaceable by a clock.** `System.nanoTime()` resets with the JVM, and
`TimeSource.monotonicMillis()` is `BOOT_WALL_MS + uptime`, so at the instant the epoch is minted it
equals the wall clock — and that instant is the only sample: `WorkerIdentity.epoch` is an immutable
`long` minted once at startup by `WorkerEpochStore.initEpoch`, so a monotonic axis would protect
elapsed-time arithmetic the epoch never performs.
Monotone across restarts is not a clock property at all; it is the persisted value. Without the
file the floor is bare `currentTimeMillis() * 1000` — the default `${java.io.tmpdir}` path is wiped
with the container, so this is the default posture unless a volume is mounted — and a value already
broadcast stays high after a clock rollback, a VM snapshot restore or a host that earlier ran ahead,
so restarting stops being a remedy: every start re-derives the same low value. The App drops the
lower heartbeat, reports carry the stale epoch and are fenced by `ReportConsumer`, decisions fail
`isCurrentIncarnation`, and the record ages out of the liveness window — the restarted Worker is
effectively dead to the cluster. With the file, `max(previous + 1, floor)` makes restart the remedy
again.

**The heartbeat carries state, not a bare ping.** Each heartbeat message carries the sender's
`epoch`, so one periodic message serves restart detection and liveness on the same cadence. A
payload-free ping would need a second topic and a second schedule for a fact the App reads with the
arrival itself. The loaded rule set's fingerprint stays on the local detection endpoint: no component
compares hashes across heartbeats, and the endpoint already answers the operator's question next to
the rules it describes. The producer is a pure message builder; `WorkerScheduling` owns its cadence
together with every other periodic task, so no producer starts work during bean construction. The
heartbeat task starts immediately and runs at a fixed rate, and the repair sweep keeps a fixed delay
because its run time is work the next cadence should not absorb. Owner: `WorkerHeartbeatProducer`,
`WorkerHeartbeatMessage`, `WorkerAutoConfiguration.WorkerScheduling`.

**A heartbeat is liveness evidence on its own, so there is no readiness flag.** The Worker binds its
port before any frame can arrive, and the port is the last lifecycle step: a bound endpoint already
means the drain, the wheels and the ingest handler exist. The removed flag was a start-up grace
(`ready-grace-ms`) that reported the Worker unavailable for the first seconds of its life, and it
could not do the job it described. The App's routing predicate dropped a Worker whose heartbeat said
"not ready", so no report reached it and its HOT set stayed empty — the very condition the flag
tested to decide when it had warmed up. The window therefore always ran its full length and then
opened, which is plain added recovery latency after every restart. The first heartbeat a session
receives now arrives the moment its downlink opens, so a newly scaled or reconnecting App learns the
Worker's incarnation without waiting for the next ping. Owner: `ClusterHealth`,
`WorkerHeartbeatProducer`, `GrpcWorkerServer.onSessionOpened`.

**Mutually exclusive trailing 1-byte heartbeat state (`WorkerState`) with monotonic intra-epoch ordering.**
During rolling restarts and scale-outs, closing a Worker's listener before Apps notice drops
in-flight reports, while routing new shards immediately to a cold-booted Worker floods Apps with
false-COOLs or missed hotspots until windows fill. `WireCodec.encodeHeartbeat` carries a mandatory
trailing 1-byte state field (`[4][messageId:8][epoch:8][workerId:str][state:1]`, with no `appName`
in wire `v9`) mapped by explicit `switch` (`ACTIVE = 0x00`, `DRAINING = 0x01`, `WARMING = 0x02`,
never `.ordinal()`); `decodeHeartbeat` rejects any other byte (`bad-heartbeat-unknown-flags.hex`
uses `0x03`, positive fixtures `heartbeat.hex`, `heartbeat-draining.hex`, `heartbeat-warming.hex`).
`WorkerState.advanceTo` encapsulates strictly monotonic intra-epoch ordering
(`WARMING(0) < ACTIVE(1) < DRAINING(2)`) inside `ClusterHealth.onHeartbeat`, closing the 2.0.0 race
where a queued periodic `ACTIVE` heartbeat could land after `WorkerGracefulShutdown`'s `DRAINING`
heartbeat and flip the Worker back to routable. Previous shape: a 1-bit `HEARTBEAT_FLAG_DRAINING = 1`
flag with unconditional `record.draining = hb.draining()` overwrites. `WorkerHealthRecord` replaces
`volatile boolean draining` with `volatile WorkerState state` (keeping 64 B under compressed oops,
72 B uncompressed) rather than bit-packing into `aliveState`. Owner: `WorkerState`,
`WorkerHeartbeatMessage`, `WireCodec`, `HealthView`, `ClusterHealth`.

**Single unified `ConsistentHashRing.RingSnapshot` for zero-tearing dual-reporting and O(N) state flips.**
Maintaining separate `active` and `candidate` rings doubles hash/binary-search work and allows
mid-flush tearing between ring reconciliation and per-key routing. One immutable `RingSnapshot`
stores sorted `ACTIVE ∪ WARMING` arrays (`hashes[]`, `indexes[]`, `nodes[]`) plus a nullable
`boolean[] warming` mask and `hasActive`: one `hash(key)` + binary search resolves both the
primary (`ACTIVE` when `hasActive`, else `WARMING` for cold bootstrap) and optional `WARMING`
shadow target, capping per-key report amplification at `<= 2x` even on `N -> N+k` scale-outs.
`WARMING -> ACTIVE` flips reuse `hashes[]`/`indexes[]`/`nodes[]` in O(N) without rehashing virtual
nodes. `DefaultKeyReporter.admit()` captures one `RingSnapshot` per flush (eliminating tearing and
per-key volatile reads), lays out `ACTIVE` buckets in `[0, activeCount)` and `WARMING` buckets in
`[activeCount, count)` (eliminating a per-flush `boolean[] warming` array allocation), and enqueues
dual-report `WARMING` shards non-blocking (`offer(batch, 0L)`) with per-bucket `dualReportedKeys`
accounting only when `hasActive && hasWarming` — preventing a slow warming Worker from stalling
active traffic while cold bootstrap (`0 ACTIVE`) gives warming targets the full offer budget and `0`
dual-report count. `Shards` passes `bucketIndex::containsKey` lazily in `routePrimaryFallback`
instead of capturing a per-flush `Predicate<String>` on every normal flush. Failures prevented:
mid-flush ring/admission mismatch drops, `> 2x` report storms during multi-pod scale-out,
active-Worker head-of-line blocking behind a warming Worker, and cold-bootstrap stalls. Previous
shape: a single flat ring containing only non-draining alive nodes with per-key
`ring.locateNode(key)` reads in `DefaultKeyReporter.Shards`. Owner: `ConsistentHashRing`,
`ConsistentHashRing.RingSnapshot`, `DefaultKeyReporter`, `KeyReporter`.

**Unified multi-tenant `GrpcWorkerServer` (`PEER_APP_NAME`).** Deploying one Worker pod and port per
microservice multiplies idle JVM overhead and Service configuration. `GrpcWorkerServer` stores
per-tenant `TenantEndpoint` state initialized from `TenantAccess` (auth tokens, mTLS client identity
allowlist, and isolated `SessionRegistry`) keyed by `appName` and
resolves the authenticated tenant once during handshake into gRPC `Context`
(`TransportMethods.PEER_APP_NAME`). Both single-tenant and multi-tenant deployments use the exact
same server routing path (`broadcast(tenant, frame)`, `sessions(tenant)`, `updateAuthTokens(tenant,
tokens)`, `updateAllowedClientIdentities(tenant, identities)`), with zero cross-tenant fan-out or
credential bleed. Failure prevented: cross-tenant decision
leakage, mismatched auth tokens or client identities across tenants, and redundant per-tenant
port/process proliferation.
`GrpcWorkerServer` uses a unified `Config` object (replacing ten constructors), generates the
greeting heartbeat lazily inside `openIfAccepting` (avoiding `armWarmup()` on refused streams),
requires non-null `PEER_INSTANCE_ID`, and enforces `PEER_GROUP` (`x-zeta-group-bin`).
`GrpcAppLinks.replayFrames` routes buffered early-greeting heartbeats through `deliverHeartbeat`
(avoiding double decode), and `GrpcTransport.send(WireFrame)` fast-rejects when `!isChannelReady()`.
`WorkerAutoConfiguration` routes `TAG_SYNC` directly via `runtime.sessions()`. Owner:
`GrpcWorkerServer`, `GrpcAppLinks`, `GrpcTransport`, `TransportMethods`.

**Spring Cloud `discovery://` bridge and isolated event wiring.** Environments running Eureka,
Nacos, or Consul through Spring Cloud need dynamic Worker resolution without forcing
`spring-cloud-commons` onto non-Cloud users. `DiscoveryClientWorkerDiscovery` parses
`discovery://<serviceId>[?port-meta=<key>&default-port=<port>&group=<name>&group-meta=<key>]`
(sharing `WorkerUri.parseQueryParams` and `WorkerUri.ENDPOINT_ORDER` with `DnsWorkerDiscovery`;
default metadata key `zeta.grpc.port`, default port `9090`, optional pool-group constraint from a
literal `group` or an instance metadata key `group-meta`), returns sorted deduplicated endpoints,
and preserves live streams on transient registry errors. `ZetaGrpcTransportAutoConfiguration.SpringCloudDiscoveryConfiguration`
isolates `DiscoveryClient`, `HeartbeatEvent`, and `InstanceRegisteredEvent` listeners behind
`@ConditionalOnClass(name = "org.springframework.cloud.client.discovery.DiscoveryClient")` so the
outer auto-configuration class carries zero Spring Cloud bytecode references. For integration tests,
`ZetaWorkerContainer` (optional Testcontainers wrapper in `transport-grpc`) launches
`ghcr.io/hyshmily/zeta-worker:2.0.0`, waits on `/actuator/health/readiness`, and exposes
`workerEndpoint()` / `managementBaseUrl()`. Custom Spring Boot Workers can compose
`io.github.hyshmily:zeta-worker` directly from Maven Central alongside a Spring Cloud discovery
starter to register `zeta.grpc.port` metadata without colliding with standalone
`META-INF/zeta-worker/` defaults. Failure prevented: `NoClassDefFoundError` in plain
Spring Boot apps without Spring Cloud and flaky manual container setup in downstream tests. Owner:
`DiscoveryClientWorkerDiscovery`, `ZetaGrpcTransportAutoConfiguration`, `ZetaWorkerContainer`.

**A steady-state heartbeat is decoded once and stays off the refresh lock.** `GrpcAppLinks.onFrame`
decodes a `TAG_HEARTBEAT` once and passes the decoded `WorkerHeartbeatMessage` to the pre-decoded
downlink consumer (`ZetaGrpcTransportAutoConfiguration.acceptHeartbeat`), instead of handing the
frame to the dispatcher to decode a second time. When the link is already `BOUND` to the same
`workerId`, the heartbeat takes a lock-free field comparison and skips `bind()` and the `refreshLock`
path entirely; only a new id takes the rebind lock. The previous steady path decoded twice and
acquired the refresh lock on every heartbeat. Owner: `GrpcAppLinks.onFrame`, `GrpcAppLinks.bind`,
`ZetaGrpcTransportAutoConfiguration.DownlinkDispatcher.acceptHeartbeat`.

**The alive-Worker gauge counts records without a set.** `HealthView.aliveWorkerCount()` defaults to
`getAliveWorkerIds().size()`, while `ClusterHealth` overrides it to walk its health records once and
count live entries under one clock sample. `ZetaMicrometerAutoConfiguration` binds
`zeta.cluster.workers.alive` to `aliveWorkerCount()`, so scraping the gauge no longer allocates a
`HashSet` of Worker ids per scrape. Owner: `HealthView.aliveWorkerCount`, `ClusterHealth.aliveWorkerCount`,
`ZetaMicrometerAutoConfiguration`.

**A heartbeat is tenant- and group-scoped by the stream.** Under the removed shared broker the topic
exchange and the `heartbeat.*` binding were global, so every App received every Worker's heartbeat
and put a foreign Worker into its ring. The stream scopes it structurally: the Worker's shared frame
channel (`WorkerAutoConfiguration.GrpcWorkerTransportConfiguration.frameSender`) broadcasts a
heartbeat frame only to the sessions registered under one `app-name` and `group`, authenticated at
`startCall` via `x-zeta-app-name-bin` and `x-zeta-group-bin` (replacing the `Hello` handshake and
per-frame `appName`). Owner: `WorkerHeartbeatProducer`, `ZetaGrpcTransportAutoConfiguration`.

**Health is one third of observed Workers.** Healthy when at least `ceil(observedWorkers/3)`
are alive, floored at 1. `observedWorkers` is every Worker id ever seen in a heartbeat record:
records are added on the first heartbeat and replaced on a newer epoch. `HealthView.removeRecord`
exists for an external caller that has confirmed a Worker dead, but no production path calls it, so
the denominator never shrinks on its own and a transient blip cannot collapse the threshold.
`zeta.cluster.min-alive-workers` overrides it with an absolute count. A single surviving
Worker is deliberately healthy: report traffic is compressed and batched, so one Worker can serve
the cluster, and degrading on every partial failure would be worse. The override is folded into
the one `ClusterHealth` factory behind the shared bean, and every consumer injects that bean
rather than building a private view: a locally built view would miss heartbeat updates and
silently disagree with the rest of the process. Owner:
`ZetaRuntimeAutoConfiguration.zetaClusterHealthView`.

**A non-positive heartbeat window is a configuration error, not an always-dead cluster.**
`ClusterHealth` rejects `heartbeatTimeoutMs <= 0` and a negative health-cache TTL at construction:
a zero window makes `now - lastHeartbeat < timeout` false for every record, so every Worker is
declared dead the instant it arrives and the cluster silently degrades forever. The endpoint has no
synthetic zero-timeout view: without a wired health view it reports the current ring snapshot and
does not rebuild it, so an empty liveness set can never empty a live ring. Owner: `ClusterHealth`, `ZetaEndpoint`.

**The heartbeat fast path allocates, logs and invalidates nothing.** A same-epoch heartbeat
mutates the existing record in place, so no record or cache entry is created, and the
cluster-health cache is invalidated only when the Worker's liveness verdict actually flips.

**An outage-length gap never feeds the adaptive window.** Only an inter-arrival interval shorter
than the static `heartbeatTimeoutMs` updates the Jacobson/Karels estimate. A longer gap means the
Worker was already considered dead by the static window; using it as a latency sample would pin the
adaptive timeout at the ceiling and keep a healthy recovery marked dead (RFC 6298 isolates exactly
these samples). The static ceiling is passed to the record for the filter, not the tightened
effective timeout, so ordinary jitter can never exclude a legitimate sample. Owner:
`ClusterHealth.WorkerHealthRecord.onHeartbeatSample`.
The cached verdict is one packed `long`: bit 0 is the verdict, bits 1..42 the computation instant as
an offset from the view's own construction sample, bits 43..63 the invalidation generation.
Invalidation advances the generation and clears the low bits, so a publish racing it cannot match the
word it read; the rare invalidation path allocates nothing. The offset, not the sample, is what the
field holds: a 42-bit absolute instant only fits a wall-clock-anchored axis (2109 for milliseconds
since the epoch) and a negative sample shifted into the field wraps to a large positive number, so
`now - computed` became hugely negative, the "younger than the TTL" test succeeded on every call, and
a stale `healthy` verdict pinned itself until the process restarted. An offset is small on any
anchor, the age is a subtraction of two non-negative numbers, and a sample that fell behind the anchor
simply misses the cache; the window becomes ~139 years from construction instead of an absolute era.
A join or re-join is logged after the record lock is released, while the joined/re-joined decision is
taken under it, which keeps the report exactly-once under racing heartbeats. Owner: `ClusterHealth`.

**The heartbeat clock sample is taken under the record lock.** Two heartbeats can arrive out of
scheduler order; sampling `monotonicMillis` before acquiring `recordLock` let the older sample
win the lock second and move `lastAnyHeartbeatTime` backwards, and a same-epoch record could be
overwritten with an older `ready`/arrival pair. The sample is therefore the first statement inside
the monitor, so the record mutation and the global watermark share one ordered instant. Owner:
`ClusterHealth.onHeartbeat`.

**One field carries the evidence instant, and only that.** A per-Worker record holds the last
alive-evidence monotonic instant in one volatile `long`; one volatile read in `isAlive` settles
liveness, and the same instant feeds the adaptive estimator. The field is the timestamp itself rather
than a packed word, because the word's spare bit only ever held the readiness flag this design
removed: packing it forced an arithmetic shift on every read and made a negative monotonic instant a
special case to reason about. Owner: `ClusterHealth.WorkerHealthRecord`.

**Liveness windows adapt per Worker (Jacobson/Karels).** The effective timeout for a Worker is
the SRTT + RTTVAR estimate over its heartbeat inter-arrival — the Linux `tcp_rtt_estimator`
RTO shape — clamped into `[adaptive-floor-ms, timeout-ms]`. RTTVAR is stored **4× scaled**
(`rttVar4xMs`, like the kernel's `mdev_us`), so the estimate adds it once and the `|err|` term
enters with RFC 6298's β = 1/4; storing it unscaled while also multiplying by 4 in the estimate
made the window `SRTT + 16·E|err|`, so a few milliseconds of jitter pushed it to the static
ceiling and the adaptation bought nothing. The static `timeout-ms` demotes from a flat threshold
to the warm-up window (first 8 samples) and the ceiling; the RTTVAR floor is 4 × 200 ms and the
shrink branch decays with 1/8 gain (the Eifel refinement) so one fast beat does not deflate the
window. Only heartbeat arrivals feed the estimator. Net effect: dead-Worker detection tightens
from the full static window to a few heartbeat intervals while jittery Workers get proportionally
wider windows instead of flapping. The estimator lives in the record itself; its published word is
negative during warm-up (a countdown from `-8` to `-1`) and non-negative once the derived timeout
is trusted, so one volatile read answers both "is it warmed up" and "what is it". Every consumer
of liveness (ring routing, health gate, incarnation checks) shares the same per-record
judgment. Owner: `ClusterHealth.WorkerHealthRecord`.

**The Worker's configuration is an auto-configuration, not a scanned `@Configuration`.** It lives
under the Worker application's scan base package, so a plain `@Configuration` was picked up by
component scanning before `@EnableAutoConfiguration`'s deferred imports registered the common
module. Its `@ConditionalOnMissingBean` factories were therefore decided against an incomplete bean
set — the fallback report converter could win over the common converter, and any future overlapping
bean would fail with a definition-override error. The class is now an unqualified `@AutoConfiguration`
(the ordering it once declared against `ZetaAmqpAutoConfiguration` went with that class) and is listed
in the Worker's `AutoConfiguration.imports`; Spring Boot's
auto-configuration exclude filter keeps component scanning from registering it. Owner:
`WorkerAutoConfiguration`, `WorkerApplication`.

**The Worker's identity is explicit, not ambient.** `zeta.worker.node-id` is resolved before
`INSTANCE_ID` and the auto-generated fallback — a Worker deliberately reads no `zeta.cluster.*`
identity — and it names both the Worker's session identity on the stream and the default epoch
file. Relying on `INSTANCE_ID` alone left the Worker with a random id whenever the deployment did
not inject it: every restart changed the epoch-file name (so the persisted epoch was lost and Apps
treated the process as a fresh incarnation). The random fallback still exists for a local run, but
it logs a WARN naming the two stable sources (`zeta.worker.node-id` and `INSTANCE_ID`). Owner:
`WorkerProperties.nodeId`, `WorkerAutoConfiguration.workerIdentity`.

**The planes are separated by tag, encoder and thread pool.** Heartbeats travel as heartbeat frames,
decisions as decision frames, on the same downlink session; each is encoded by its own sender
(`WorkerHeartbeatProducer` and `WorkerBroadcaster`) and handed to the session through one shared
`FrameSender`, bounded by frame count, so a frame that finds the bound reached is dropped for that
session and counted rather than blocking the funnel. Cache-sync frames travel in the session's
separate sync queue, which also carries the payload-byte bound. Both planes are fire-and-forget — a
lost beat heals on the next one, a lost decision on the next promotion, reconnect snapshot, lease
eviction, or Worker restart. A heartbeat must never be blocked by decision traffic or a stalled
peer: the session drains its control queue ahead of sync, heartbeat emission runs on a dedicated
single-thread `workerControlScheduler`, and a separate single-thread `workerSweepScheduler` runs the
periodic sweeps whose walks over the window table and the HOT registry can occupy a thread for tens
of milliseconds.

**The Worker's senders own the frame they publish.** `WorkerAutoConfiguration` binds a shared
`ServerFrameSender` (wrapping `GrpcWorkerServer`) and per-tenant `SessionRegistry` handles
(`server.sessions(tenant)`), and the broadcaster and heartbeat producer encode their own frames
(stamping node id and epoch — tenant and pool group are authenticated once at `startCall`), so no
wrapper class sits between a decision and its bytes. The app-plane nested configurations
(`ReportPlane`, `SyncPlane`, `DecisionPlane` in `ZetaClusterAutoConfiguration`) are disabled
whenever `zeta.worker.enabled=true`, so a Worker never builds an unfed `KeyReporter` or a context
that requires the app-side L1 table. The worker-mode guard is part of every app-plane nested
configuration, not only the report one: a shared config that leaves sync or the worker listener
enabled must not fail a Worker's startup with a missing `Cache`/`EntryLifecycle` bean. Owner:
`WorkerAutoConfiguration`, `TenantRuntime`, `ZetaClusterAutoConfiguration`.

## Reporting

**Startup is a state, not a boolean.** `DefaultKeyReporter` uses `NEW → STARTING → RUNNING` with
`FAILED` retryable and `STOPPED` terminal. A dispatcher that fails to start is shut down (the
consumer pool), the state becomes `FAILED` instead of leaving
`started=true`, and a later `start()` may retry. A stop racing `STARTING` wins: the freshly built
dispatcher is closed rather than published. This keeps an optional reporter honest — a failed
leg is visible and recoverable, not a silent drop on every publish.

**The routing epoch is captured with the ring.** One flush reconciles the ring and reads every
routable node's epoch into the same `Admission`; per-key batches use that captured epoch, never a
post-routing `epochOf`. A Worker restart therefore drops the whole batch at the receiver's
incarnation check instead of re-basing pre-restart counts onto the new epoch. The epoch read is
fused with the liveness and non-draining check in `HealthView.routableEpochOf(workerId, now)` (and
`aliveEpochOf(workerId, now)` for non-routing callers; both are overridden in `ClusterHealth` with a
single `records.get(workerId)` lookup, halving per-flush map probes and closing the TOCTOU window
between `epochOf`, `state`, and `isCurrentIncarnation`): a Worker that is absent, draining, or went
stale between the snapshot and the epoch read returns `UNKNOWN_EPOCH` and is omitted, so pre-restart
or draining counts are not stamped with an incarnation that cannot serve them. When no routable
Worker has a captured epoch the admission is empty, and the flush is censored exactly like a
no-alive-Worker cycle: it is dropped (and counted in the dead-Worker ledger) instead of routing
each key through a predicate that can never match. Routing then uses the captured bucket index as
its liveness predicate: a concurrent ring rebuild may expose a new owner without a captured epoch,
and the key walks past it to a captured node instead of being dropped as unroutable. Owner:
`DefaultKeyReporter`, `HealthView`, `ClusterHealth`.

**One admitted Worker routes without the ring; many prebuild their shards.** A flush used to ask
the ring for every key (`FNV-1a`, a binary search over 500 virtual nodes, a wrap-around walk), then
test the answer against the epoch map and look the shard up — three hash-table touches per key, and
a fourth walk when the fast answer was not admitted. The shard table is now built once per flush
from the captured epochs, and a key's bucket _is_ the admission answer: one map read of the ring's
node, with the walk repeated only when that node is not admitted. A flush with exactly one admitted
Worker skips the ring and the read altogether — every key has the same target, so hashing it only
to compare the result against a singleton map produced the same batch one probe later. A prebuilt
bucket that received no keys is skipped before it becomes a batch. The per-shard initial capacity is
the plain expected key count: the shard is a flat array pair, and sizing it with the `HashMap`
constructor formula (`entries / 0.75`) allocated a third again as much memory as the entries could
ever use. Owner: `DefaultKeyReporter.Shards`, `DefaultKeyReporter.enqueueShards`.

**Every timed-out, interrupted or shutdown-withdrawn batch is visible in both ledgers.** The queue
path counts a timed-out or shutdown-withdrawn batch in `DispatcherStats.dropped`; the path that
exhausts the shared offer budget while routing the remaining targets must do the same, or the public
dropped count silently under-reports exactly the stalls the dispatcher exists to expose.
`recordDropped` is the one increment for a batch the routing layer never offered. An interrupt
during the offer is a shutdown signal, but the batch is still lost, so `enqueue` advances the same
ledger before returning. The key-level counters
(unroutable, no alive Worker, queue-refused) are exposed as `RoutingStats` instead of living only
in log lines. A publisher call that throws is added to `DispatcherStats.publishFailed` and exposed
as `report.publishFailed` / `zeta.reporter.publish.failed`: before that, a transport outage
only produced a WARN per batch while the queue still had room, so the stall was invisible to every
counter until the queue overflowed. Owner: `DefaultKeyReporter.enqueueShards`,
`DefaultKeyReporter.consumeLoop`, `KeyReporter.DispatcherStats`, `KeyReporter.RoutingStats`.

**Empty snapshots still reflect real zero-traffic windows.** `WaveCounter` delivers empty
windows (only `destroy` suppresses a final empty batch) so downstream listeners and empty-tide
backoffs observe idle periods rather than stalling on stale non-empty samples. Owner:
`WaveCounter`, `AccessCounter`.

**The bounded queue is the only producer backpressure.** Reports are aggregated by `AccessCounter`
and published in batches through a bounded dispatch queue; a consumer hands each batch to a
non-blocking sink, so a peer that stops reading becomes a refused batch counted in `publishFailed`
rather than a blocked consumer; the queue bound remains the producer's only backpressure. The
queue's default (1024 batches) covers one 5 s staleness window at ~200 batches/s, and a batch
older than 5 s is discarded on dequeue: the backlog is bounded in count and in age together, and a
transient stall is absorbed rather than shed. A full queue blocks the offering thread for at most
`queue-offer-timeout-ms` **for the whole flush**, not once per routed Worker, and then switches to
non-blocking `offer` for the remaining shards, dropping only those whose offer still fails. The previous shape paid the timeout per target: on an N-worker ring one tide could
block for N × 100 ms and delay the local sketch merge behind it, letting the cold table fill and
drop new keys. The detector merge now runs before the reporter leg for the same reason — a remote
stall must not become a local-detection stall. A zero timeout is a **mode**, not a spent budget:
it issues a non-blocking `offer` for every shard and never enters the deadline check, so an empty
queue accepts immediately instead of dropping the whole flush. Owner: `DefaultKeyReporter.Dispatcher`,
`DefaultKeyReporter.enqueueShards`, `AccessCounter.onTide`.

**Reports go up as `report` frames; decisions go down as `decision` frames.** `ReportSink` is the only
egress for App reports, and each Worker receives the batches this instance routed to it on that
Worker's uplink session. A decision and a heartbeat leave a Worker as encoded frames on the same
shared channel, and no App-side bean of that type exists, so no injection can take the report egress
for a decision channel; when both were broker destinations selected by type, a type-only lookup could
select the decision exchange and leave the report queue with consumers but no ingress. Owner:
`GrpcReportSink`, `WorkerBroadcaster`, `WorkerHeartbeatProducer`,
`ZetaClusterAutoConfiguration.ReportPlane`.

**There is no publish watchdog because a publish cannot block.** Every `ReportSink.publish` is a
non-blocking hand-off: the stream transport refuses a frame when its flow-control window is closed
instead of waiting, and a custom sink is outside the reporter's contract. The previous per-consumer
deadline slot armed before and disarmed after each batch, sampled the clock and shared a 100 ms
timer thread with a lock — overhead on the hot path that could only interrupt a call that never
waited. A throwing sink is still counted in `publishFailed`; the consumer survives. Owner:
`DefaultKeyReporter.Dispatcher.processBatch`.

**A consumer survives a throwing health probe and never swallows fatal `Error`s.** The incarnation
check runs on the consumer thread before every publish, wrapped in a `RuntimeException` guard inside
`processBatch` that counts the batch as dropped, logs once per failed batch, and keeps the consumer
alive. `Dispatcher.start()` starts each consumer via `consumers.execute(this::consumeLoop)` rather
than `submit(...)`: the previous `submit` shape trapped any uncaught `Error` (such as
`OutOfMemoryError` or a linkage error) inside a discarded `Future`, silently shrinking the fixed
consumer pool with no uncaught-exception log. Queue capacity, consumer count, and the offer budget
are validated in the constructor so a zero-sized pool or a negative budget fails bean creation
instead of `start()`. Owner: `DefaultKeyReporter.Dispatcher`.

**Dropping is the designed outcome.** A dropped batch is lost: `WaveCounter` swaps its table per
tide, so the next tide carries new counts, not the dropped ones — a sustained drop biases every
key's measured rate down by the drop ratio. That is accepted because the queue absorbs the
transient case, and a permanent stall would lose the reports anyway. Nothing retries a dropped
batch, and no publisher confirm is requested. Owner: `DefaultKeyReporter`.

**Flush cadence uses a fixed `zeta.report.interval` base with `TidePacer` ramping.** The dynamic
`ReportFeedLoop` rate-space controller (`report-interval-tuning`, `report-interval-target-batch`,
`min-ms`/`max-ms`) was removed (see [Ruled out](ruled-out.md)). `zeta.report.interval` (default
`50ms`) is the fixed base interval; `TidePacer` compresses toward `50ms` under backlog pressure and
stretches idle cycles up to `2×` via the empty-tide ladder, keeping behavior predictable with one
controller instead of two. Owner: `KeyReporter`, `AccessCounter`, `TidePacer`.

**Cadence quantizes the detection window.** `addCountAtSlice` places a whole reported batch in the slice
of its arrival and `ReportMessage` has no span, so the Worker cannot spread a batch across the
interval it accumulated over. A 1 s window at an 800 ms cadence holds one or two batches — the
second can carry up to 800 ms of extra traffic, ~1.6× a steady one-second count — while the 50 ms
default holds ~20 and tracks closely. The window sum is a count-per-window estimate, not a
count-per-second measurement: when a threshold must mean counts per second, keep
the report interval well below `zeta.worker.window`. Note (Rule 15 measurement gap): no raw cadence
sweep table is archived under `docs/design/`; keep the `README.md` latency block as the current
measured baseline. Owner: `SlidingWindowDetector`, `DefaultKeyReporter`.

**Fixed-cadence operating point.** Keep `zeta.report.interval` well below the default 1 s Worker
window so each window holds multiple samples instead of over-counting across boundaries:

```yaml
zeta:
  report:
    enabled: true
    interval: 50ms # fixed base reporting interval inside the 1s Worker window
```

**Reports are fenced by the target Worker's incarnation.** `ReportMessage.targetEpoch` captures
the target's epoch when the batch is routed, and `ReportConsumer` drops any report whose epoch
differs from its own (including `HealthView.UNKNOWN_EPOCH`). The App's bounded dispatcher outlives a
restart, so replaying pre-restart windows into a fresh
detector would confirm HOT from old traffic. The batch is stamped at routing time, not publish
time — otherwise a batch already in the dispatcher would be re-based onto the new incarnation.
The epoch is node-local and monotone at boot (`max(previous + 1, wall clock)`), so a restarted
Worker always has a strictly newer value.

**Logs are plain SLF4J, split by category.** A per-operation failure — a failed send, a loader
exception, a batch that failed to apply — logs at WARN/ERROR on every occurrence, with the
throwable attached. A designed degradation or a load rejection — an executor refusing a batch, a
per-key queue full, a ring probe exhausting its cycle, an epoch-fenced drop, a malformed wire
body — logs at DEBUG, because the cumulative counter (or meter) is the operational signal and a
per-message line under a systemic condition is a log flood rather than diagnosis. No call site
throttles.

Owner: `KeyReporter`, `GrpcReportSink`,
`ReportConsumer`.

**Cluster planes share one gate.** `zeta.cluster.enabled` is unset (`null`) by default: cluster
mode auto-activates whenever `zeta.workers` is non-empty or a `WorkerDiscovery` bean is registered
(unless `zeta.worker.enabled=true`). When active, the report plane, its hash ring, the sync and
decision planes and the stream transport activate together, and each plane's own `enabled` flag
overrides that default when partial composition is wanted. The
failure this closes: the previous shape had three default-false plane flags and derived transport
activation from them, so joining a cluster meant coordinating a Worker endpoint configuration with
three separate switches — static setups carried a `discovery: static` selector plus repeated
`node-id`/`address` pairs — and forgetting one switch left that plane silently unwired while the App
started cleanly and served from L1. A missing `report.enabled` in particular meant no counts reached
any Worker, so hot keys stayed cool with nothing in the log. Owner: `ZetaClusterAutoConfiguration`,
`ZetaGrpcTransportAutoConfiguration`, `ZetaReportProperties`, `CacheSyncProperties`, `DecisionProperties`.

**A report frame is bounded by bytes, not only by entries.** `ReportMessage.MAX_FRAME_BYTES` caps
the encoded frame (128 KiB, inside the default 256 KiB HTTP/2 window), and `enqueueTarget` cuts a
shard at that budget as well as at `MAX_ENTRIES`. The entry cap bounds nothing about the payload:
100 000 keys of ~100 bytes are ~10 MB, which `GrpcTransport.send` refuses outright. The failure
this closes: one long-keyed shard became a frame over the peer's inbound limit, the transport
dropped the whole frame silently, and every key in it lost its window — with only one WARN per
process to say so. The budget check runs **before** adding an entry's bytes and includes the fixed
frame header (`HEADER_BYTES = 30L` with no `appName` in `v9`): the previous loop appended the
oversized key first and only then broke, so 500 normal keys were packed behind one oversized key
and the whole frame was rejected — 500 innocent keys lost their window because of one. A single
entry's worst case is `3 * chars + 14` (5-byte length prefix plus a 9-byte positive varlong), not
`+13`. Owner: `ReportMessage`, `DefaultKeyReporter.enqueueTarget`, `DefaultKeyReporter.frameSize`,
`DefaultKeyReporter.encodedEntryBytes`.
