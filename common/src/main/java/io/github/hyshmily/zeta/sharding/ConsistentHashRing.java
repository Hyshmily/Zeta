/*
 * Copyright 2026 Hyshmily. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.hyshmily.zeta.sharding;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.util.Hashes;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Consistent hash ring for Worker shard routing, backed by sorted arrays for O(log n + k) lookups
 * (design decisions: topology).
 *
 * <p>Each physical node is replicated across the ring with {@code virtualNodeCount} virtual nodes,
 * all mapped to the same physical {@code nodeId}. One sorted array holds {@code ACTIVE ∪ WARMING}
 * nodes alongside an optional {@code warming[]} mask so a single hash and binary search yields both
 * the primary ({@code ACTIVE}, falling back to {@code WARMING} when none is active) and any
 * {@code WARMING} shadow target. State-only transitions between {@code WARMING} and {@code ACTIVE}
 * reuse the sorted arrays in O(N) without rehashing virtual nodes.
 *
 * <p>A rebuild publishes one immutable {@link RingSnapshot} through a single
 * {@link AtomicReference}, so readers never observe a partial ring and {@link #locateNode(String)}
 * stays lock-free. The class is not final and the public methods are overridable, so a lightweight
 * test double can replace it.
 */
@Internal
@Slf4j
public class ConsistentHashRing {

  /** Published by every empty rebuild, so an empty ring never allocates. */
  private static final RingSnapshot EMPTY_SNAPSHOT = new RingSnapshot(
    new int[0],
    new int[0],
    new String[0],
    null,
    false,
    Set.of(),
    Set.of(),
    Set.of()
  );

  /** Maximum Worker IDs shown in the ring-rebuilt INFO log before truncation. */
  private static final int REBUILD_LOG_MAX_NODE_IDS = 20;

  /** Receives the resolved primary target and optional warming shadow target for one key. */
  @Internal
  @FunctionalInterface
  public interface TargetConsumer {
    void accept(String primary, @Nullable String warming);
  }

  /**
   * Immutable ring snapshot, held only behind an {@link AtomicReference} and always consumed
   * field-wise so a full report flush routes every key against a single membership and
   * lifecycle-state view without tearing.
   *
   * <p>A ring slot's physical node is {@code nodes[indexes[slot]]}: {@code indexes} stores the
   * index rather than the node ID, so each slot costs one {@code int}
   * (design decisions: topology).
   */
  @Internal
  public static final class RingSnapshot {

    /** Sorted hash values of all virtual nodes across {@code live}. */
    private final int[] hashes;
    /** Index into {@code nodes} for each ring slot, aligned with {@code hashes}. */
    private final int[] indexes;
    /** Sorted physical node IDs: their index is the identity used by {@code warming} and dead-sets. */
    private final String[] nodes;
    /** Per-node warming flag aligned with {@code nodes}, or {@code null} when no node is warming. */
    private final boolean @Nullable [] warming;
    /** True when at least one ACTIVE node is present in this snapshot. */
    private final boolean hasActive;
    /** Unmodifiable set of ACTIVE physical node IDs. */
    private final Set<String> active;
    /** Unmodifiable set of WARMING physical node IDs. */
    private final Set<String> warmingNodes;
    /** Unmodifiable union of ACTIVE and WARMING physical node IDs. */
    private final Set<String> live;

    private RingSnapshot(
      int[] hashes,
      int[] indexes,
      String[] nodes,
      boolean @Nullable [] warming,
      boolean hasActive,
      Set<String> active,
      Set<String> warmingNodes,
      Set<String> live
    ) {
      this.hashes = hashes;
      this.indexes = indexes;
      this.nodes = nodes;
      this.warming = warming;
      this.hasActive = hasActive;
      this.active = active;
      this.warmingNodes = warmingNodes;
      this.live = live;
    }

    public boolean isEmpty() {
      return hashes.length == 0;
    }

    public boolean hasActive() {
      return hasActive;
    }

    public boolean hasWarming() {
      return warming != null;
    }

    public Set<String> activeNodes() {
      return active;
    }

    public Set<String> warmingNodes() {
      return warmingNodes;
    }

    public Set<String> nodes() {
      return live;
    }

    /**
     * Returns the primary owner for {@code key}: the first clockwise {@code ACTIVE} node when
     * {@link #hasActive()} is {@code true}, or the first clockwise {@code WARMING} node during
     * cold bootstrap.
     */
    public @Nullable String locatePrimary(String key) {
      if (hashes.length == 0) {
        return null;
      }
      int start = slotFor(hashes, hash(key));
      int first = indexes[start];
      boolean[] mask = warming;
      if (mask == null || !hasActive || !mask[first]) {
        return nodes[first];
      }
      int activeIndex = findNextActive(start, mask);
      return nodes[activeIndex >= 0 ? activeIndex : first];
    }

    /**
     * Returns the primary owner for {@code key} admitted by {@code isAdmitted}, preferring
     * {@code ACTIVE} nodes when {@link #hasActive()} is {@code true} and falling back to the first
     * admitted {@code WARMING} node only if no admitted {@code ACTIVE} node exists.
     */
    public @Nullable String locatePrimary(String key, Predicate<String> isAdmitted) {
      int slots = hashes.length;
      if (slots == 0) {
        return null;
      }
      int start = slotFor(hashes, hash(key));
      int first = indexes[start];
      boolean[] mask = warming;
      boolean firstWarming = mask != null && mask[first];
      String firstAdmittedWarming = null;
      if (!hasActive || !firstWarming) {
        if (isAdmitted.test(nodes[first])) {
          return nodes[first];
        }
      } else if (isAdmitted.test(nodes[first])) {
        firstAdmittedWarming = nodes[first];
      }

      int nodeCount = nodes.length;
      long visitedMask = nodeCount <= Long.SIZE ? 1L << first : 0L;
      long[] visitedWords = nodeCount <= Long.SIZE ? null : new long[(nodeCount + 63) >>> 6];
      if (visitedWords != null) {
        visitedWords[first >>> 6] = 1L << (first & 63);
      }

      int visitedCount = 1;
      int slot = start;
      while (visitedCount < nodeCount) {
        if (++slot >= slots) {
          slot = 0;
        }
        if (slot == start) {
          break;
        }
        int node = indexes[slot];
        if (visitedWords == null) {
          long bit = 1L << node;
          if ((visitedMask & bit) != 0L) {
            continue;
          }
          visitedMask |= bit;
        } else {
          int word = node >>> 6;
          long bit = 1L << (node & 63);
          if ((visitedWords[word] & bit) != 0L) {
            continue;
          }
          visitedWords[word] |= bit;
        }
        visitedCount++;

        String nodeId = nodes[node];
        boolean isWarming = mask != null && mask[node];
        if (!isWarming) {
          if (isAdmitted.test(nodeId)) {
            return nodeId;
          }
        } else if (firstAdmittedWarming == null && isAdmitted.test(nodeId)) {
          firstAdmittedWarming = nodeId;
        }
      }
      return firstAdmittedWarming;
    }

    /**
     * Walks distinct physical nodes clockwise from {@code key}'s slot against one monotonic clock
     * sample. When {@code candidateOwner} is {@code null}, returns the first routable {@code ACTIVE}
     * node or the first routable {@code WARMING} node if none is active. When {@code candidateOwner}
     * is non-null, returns {@code candidateOwner} iff it is the first routable {@code ACTIVE} node
     * or a routable {@code WARMING} node preceding it, else {@code null}.
     */
    private @Nullable String resolveOwner(String key, @Nullable String candidateOwner, HealthView healthView) {
      int slots = hashes.length;
      if (slots == 0) {
        return null;
      }

      long now = TimeSource.monotonicMillis();
      int start = slotFor(hashes, hash(key));
      int first = indexes[start];
      String firstId = nodes[first];
      WorkerState firstState = healthView.routableStateOf(firstId, now);
      if (firstState == WorkerState.ACTIVE) {
        return candidateOwner == null || candidateOwner.equals(firstId) ? firstId : null;
      }
      if (firstState == WorkerState.WARMING && candidateOwner != null && candidateOwner.equals(firstId)) {
        return firstId;
      }

      int nodeCount = nodes.length;
      String firstWarming = candidateOwner == null && firstState == WorkerState.WARMING ? firstId : null;
      long visitedMask = nodeCount <= Long.SIZE ? 1L << first : 0L;
      long[] visitedWords = nodeCount <= Long.SIZE ? null : new long[(nodeCount + 63) >>> 6];
      if (visitedWords != null) {
        visitedWords[first >>> 6] = 1L << (first & 63);
      }

      int visitedCount = 1;
      int slot = start;
      while (visitedCount < nodeCount) {
        if (++slot >= slots) {
          slot = 0;
        }
        if (slot == start) {
          break;
        }
        int node = indexes[slot];
        if (visitedWords == null) {
          long bit = 1L << node;
          if ((visitedMask & bit) != 0L) {
            continue;
          }
          visitedMask |= bit;
        } else {
          int word = node >>> 6;
          long bit = 1L << (node & 63);
          if ((visitedWords[word] & bit) != 0L) {
            continue;
          }
          visitedWords[word] |= bit;
        }
        visitedCount++;

        String nodeId = nodes[node];
        WorkerState nodeState = healthView.routableStateOf(nodeId, now);
        if (nodeState == WorkerState.ACTIVE) {
          return candidateOwner == null || candidateOwner.equals(nodeId) ? nodeId : null;
        }
        if (nodeState == WorkerState.WARMING) {
          if (candidateOwner != null) {
            if (candidateOwner.equals(nodeId)) {
              return nodeId;
            }
          } else if (firstWarming == null) {
            firstWarming = nodeId;
          }
        }
      }
      return firstWarming;
    }

    /**
     * Returns the {@code WARMING} shadow owner for {@code key}, or {@code null} when the key's
     * first clockwise slot is already {@code ACTIVE}, the ring is empty, or no {@code ACTIVE} node
     * exists (in cold bootstrap, the warming node is the primary owner).
     */
    public @Nullable String locateWarming(String key) {
      boolean[] mask = warming;
      if (hashes.length == 0 || mask == null || !hasActive) {
        return null;
      }
      int first = indexes[slotFor(hashes, hash(key))];
      return mask[first] ? nodes[first] : null;
    }

    /**
     * Resolves both the primary target and optional warming shadow target for {@code key} in one
     * hash and binary search. During cold bootstrap ({@code !hasActive}), the warming node is
     * delivered as {@code primary} with a {@code null} warming target.
     */
    public void locateTargets(String key, TargetConsumer consumer) {
      if (hashes.length == 0) {
        return;
      }
      int start = slotFor(hashes, hash(key));
      int first = indexes[start];
      boolean[] mask = warming;
      if (mask == null || !hasActive || !mask[first]) {
        consumer.accept(nodes[first], null);
        return;
      }
      int activeIndex = findNextActive(start, mask);
      if (activeIndex < 0) {
        consumer.accept(nodes[first], null);
        return;
      }
      consumer.accept(nodes[activeIndex], nodes[first]);
    }

    private int findNextActive(int start, boolean[] mask) {
      int slots = hashes.length;
      int slot = start;
      for (;;) {
        if (++slot >= slots) {
          slot = 0;
        }
        if (slot == start) {
          return -1;
        }
        int candidate = indexes[slot];
        if (!mask[candidate]) {
          return candidate;
        }
      }
    }
  }

  /**
   * Number of virtual copies created per physical node on the ring.
   *
   * -- GETTER --
   * Return the number of virtual copies created per physical node on the ring.
   *
   * @return the virtual node count (positive)
   */
  @Getter
  private final int virtualNodeCount;

  /** Current immutable ring snapshot, thread-safe via {@link AtomicReference}. */
  private final AtomicReference<RingSnapshot> currentState = new AtomicReference<>(EMPTY_SNAPSHOT);

  /** The published snapshot; initialized to {@link #EMPTY_SNAPSHOT} and never set to {@code null}. */
  private RingSnapshot state() {
    return currentState.get();
  }

  /**
   * @param virtualNodeCount replicas per physical node
   * @throws IllegalArgumentException when the count is not positive: a ring with no virtual node
   *                                  cannot route anything, and the failure belongs to the
   *                                  configuration that produced it
   */
  public ConsistentHashRing(int virtualNodeCount) {
    if (virtualNodeCount <= 0) {
      throw new IllegalArgumentException("virtualNodeCount must be > 0, got " + virtualNodeCount);
    }
    this.virtualNodeCount = virtualNodeCount;
  }

  /**
   * Atomically replaces the ring with one built from the given {@code ACTIVE} nodes.
   *
   * <p>Uses the same monitor as {@link #reconcile(HealthView)}: the two entry points both publish a
   * whole snapshot, and without a shared monitor a background reconcile could overwrite a caller's
   * explicit rebuild (or vice versa) with a set the other never saw.
   *
   * @param liveNodes the set of active physical node IDs; must not be {@code null}
   */
  public synchronized void rebuild(Set<String> liveNodes) {
    applyRebuild(liveNodes, Set.of());
  }

  /**
   * Atomically replaces the ring with {@code activeNodes ∪ warmingNodes}, reusing existing sorted
   * arrays in O(N) when the combined node set is unchanged.
   *
   * @param activeNodes  the set of {@link WorkerState#ACTIVE} node IDs; must not be {@code null}
   * @param warmingNodes the set of {@link WorkerState#WARMING} node IDs; must not be {@code null}
   */
  public synchronized void rebuild(Set<String> activeNodes, Set<String> warmingNodes) {
    applyRebuild(activeNodes, warmingNodes);
  }

  /** Builds and publishes a ring snapshot. Runs under the instance monitor. */
  @GuardedBy("this")
  private RingSnapshot applyRebuild(Set<String> activeNodes, Set<String> warmingNodes) {
    if (activeNodes.isEmpty() && warmingNodes.isEmpty()) {
      currentState.set(EMPTY_SNAPSHOT);
      return EMPTY_SNAPSHOT;
    }

    Set<String> active = activeNodes.isEmpty() ? Set.of() : Set.copyOf(activeNodes);
    Set<String> warming;
    Set<String> live;
    if (warmingNodes.isEmpty()) {
      warming = Set.of();
      live = active;
    } else if (active.isEmpty()) {
      warming = Set.copyOf(warmingNodes);
      live = warming;
    } else {
      Set<String> cleanWarming = new HashSet<>(warmingNodes);
      cleanWarming.removeAll(active);
      warming = cleanWarming.isEmpty() ? Set.of() : Set.copyOf(cleanWarming);
      if (warming.isEmpty()) {
        live = active;
      } else {
        Set<String> union = new HashSet<>(active.size() + warming.size());
        union.addAll(active);
        union.addAll(warming);
        live = Set.copyOf(union);
      }
    }

    RingSnapshot previous = state();
    if (previous.hashes.length > 0 && previous.live.equals(live)) {
      boolean[] mask = buildWarmingMask(previous.nodes, warming);
      RingSnapshot reused = new RingSnapshot(
        previous.hashes,
        previous.indexes,
        previous.nodes,
        mask,
        !active.isEmpty(),
        active,
        warming,
        live
      );
      currentState.set(reused);
      return reused;
    }

    // Sorted iteration: when two physical nodes hash to the same ring slot, the lower node
    // index owns it. Without a total order two instances holding the same node set could
    // pick different owners for the colliding slot and route the same key to different
    // Workers.
    String[] nodes = live.stream().sorted().toArray(String[]::new);
    int slots = Math.multiplyExact(nodes.length, virtualNodeCount);

    // 1. Place every virtual node. Each vnode is mixed integer arithmetic — no per-vnode
    // String, no TreeMap entry — and the (hash, nodeIdx) pairs are packed into one long[]
    // that the sort below orders and deduplicates in the same pass.
    long[] packed = new long[slots];
    int placed = 0;
    for (int node = 0; node < nodes.length; node++) {
      long base = Hashes.mix64(nodes[node]);
      for (int i = 0; i < virtualNodeCount; i++) {
        // Stable per-node seed: a node's virtual positions depend only on its own ID and
        // the vnode index, so adding or removing another node never shifts them. The 64-bit
        // base keeps two IDs that collide in String.hashCode from sharing their whole set; the
        // golden-ratio stride separates the virtual positions of one node.
        long mixed = Hashes.mix64(base + i * 0x9E3779B97F4A7C15L);
        int hash = Long.hashCode(mixed);
        packed[placed++] = ((long) hash << 32) | (node & 0xFFFFFFFFL);
      }
    }

    // 2. Sort the packed pairs. The high 32 bits are the signed hash, so long ordering
    // matches Arrays.binarySearch(int[]); within one hash, the low 32 bits order node
    // indexes ascending, which is what makes the collision winner deterministic.
    Arrays.sort(packed);

    // 3. Drop duplicate hashes. A 32-bit placement space collides at large cluster sizes;
    // the first entry of each equal-hash run wins, so the lexicographically smaller node
    // keeps the slot and a node's virtual positions depend only on its own ID.
    int unique = 1;
    for (int i = 1; i < packed.length; i++) {
      if ((int) (packed[i] >> 32) != (int) (packed[i - 1] >> 32)) {
        unique++;
      }
    }

    int index = 0;
    int[] hashes = new int[unique];
    int[] indexes = new int[unique];
    for (long pair : packed) {
      int hash = (int) (pair >> 32);
      if (index == 0 || hash != hashes[index - 1]) {
        hashes[index] = hash;
        indexes[index] = (int) pair;
        index++;
      }
    }

    boolean[] mask = buildWarmingMask(nodes, warming);
    RingSnapshot ring = new RingSnapshot(hashes, indexes, nodes, mask, !active.isEmpty(), active, warming, live);
    currentState.set(ring);
    return ring;
  }

  private static boolean @Nullable [] buildWarmingMask(String[] nodes, Set<String> warming) {
    if (warming.isEmpty()) {
      return null;
    }
    boolean[] mask = new boolean[nodes.length];
    for (int i = 0; i < nodes.length; i++) {
      mask[i] = warming.contains(nodes[i]);
    }
    return mask;
  }

  /**
   * Returns the primary physical node responsible for {@code key}, skipping nodes that fail
   * {@code isAlive} and preferring {@code ACTIVE} nodes over {@code WARMING} nodes when active
   * nodes exist in the ring.
   *
   * @param key     the business key to route; must not be {@code null}
   * @param isAlive predicate returning {@code true} for eligible nodes; must not be {@code null}
   * @return the physical node ID, or {@code null} if the ring is empty or no node matches
   */
  public @Nullable String locateNode(String key, Predicate<String> isAlive) {
    Objects.requireNonNull(isAlive, "isAlive must not be null");
    RingSnapshot ring = state();
    String target = ring.locatePrimary(key, isAlive);
    if (target == null && !ring.isEmpty()) {
      log.debug(
        "Completed a full ring cycle ({} slots) for key '{}' without finding an eligible node, " +
          "all ring nodes were rejected by the eligibility predicate. Discarding this key.",
        ring.hashes.length,
        key
      );
    }
    return target;
  }

  /**
   * Fast path over the published snapshot returning the primary owner ({@code ACTIVE} when active
   * nodes exist, else {@code WARMING}).
   *
   * @param key the business key to route; must not be {@code null}
   * @return the primary physical node ID, or {@code null} when the ring is empty
   */
  public @Nullable String locateNode(String key) {
    return state().locatePrimary(key);
  }

  /**
   * Health-view variant of {@link #locateNode(String, Predicate)}: samples the monotonic clock once
   * and returns the first clockwise routable {@code ACTIVE} owner, falling back to the first
   * clockwise routable {@code WARMING} node only when no {@code ACTIVE} node is routable.
   *
   * @param key        the business key to route; must not be {@code null}
   * @param healthView the cluster-wide Worker health view; must not be {@code null}
   * @return the primary physical node ID, or {@code null} if the ring is empty or no node is routable
   */
  public @Nullable String locateNode(String key, HealthView healthView) {
    RingSnapshot ring = state();
    String target = ring.resolveOwner(key, null, healthView);
    if (target == null && !ring.isEmpty()) {
      log.debug(
        "Completed a full ring cycle ({} slots) for key '{}' without finding a routable node, " +
          "all ring nodes appear dead or draining. Discarding this key.",
        ring.hashes.length,
        key
      );
    }
    return target;
  }

  /**
   * Returns the {@code WARMING} shadow owner for {@code key} from the published snapshot, or
   * {@code null} when no warming node precedes the key's primary {@code ACTIVE} owner.
   */
  public @Nullable String locateWarmingOwner(String key) {
    return state().locateWarming(key);
  }

  /**
   * Resolves both the primary target and optional warming shadow target for {@code key} against
   * the published snapshot in one hash and binary search.
   */
  public void locateTargets(String key, TargetConsumer consumer) {
    state().locateTargets(key, consumer);
  }

  /**
   * Returns {@code true} when {@code candidateOwner} is a valid owner of {@code key} under
   * {@code healthView}: either any routable {@code WARMING} node encountered clockwise before the
   * first routable {@code ACTIVE} node, or that first routable {@code ACTIVE} node itself.
   *
   * <p>Matching all preceding {@code WARMING} nodes prevents a delayed {@code ACTIVE} heartbeat
   * during {@code N -> N+k} warm-up from letting an old owner's cross-node {@code COOL} revoke a
   * newly activated Worker's live lease.
   */
  public boolean isOwner(String key, String candidateOwner, HealthView healthView) {
    return state().resolveOwner(key, candidateOwner, healthView) != null;
  }

  /**
   * Reconciles the ring against {@code healthView}'s {@code (ACTIVE, WARMING)} topology and returns
   * the immutable {@link RingSnapshot} representing that topology.
   *
   * <p>The unchanged-set fast path is lock-free and allocation-free: the health view compares its
   * routable records against the published snapshot without materialising a set, so a report flush
   * or a COOL probe that finds no membership change neither allocates nor serialises on the rebuild
   * lock. Only a real change enters the monitor and re-checks against the snapshot another writer
   * may have published.
   */
  public RingSnapshot reconcile(HealthView healthView) {
    RingSnapshot ring = state();
    if (healthView.matchesRoutableTopology(ring.active, ring.warmingNodes)) {
      return ring;
    }

    RingSnapshot rebuilt;
    RingSnapshot previous;
    synchronized (this) {
      ring = state();
      // Always re-read under the monitor: another caller may have published a newer topology
      // between the lock-free probe and this point. Publishing the pre-lock sample would
      // overwrite that newer snapshot with an older membership, and returning it would skip a
      // membership change the health view already observed.
      Set<String> active = healthView.getActiveWorkerIds();
      Set<String> warming = healthView.getWarmingWorkerIds();
      if (ring.active.equals(active) && ring.warmingNodes.equals(warming)) {
        return ring;
      }
      rebuilt = applyRebuild(active, warming);
      previous = ring;
    }
    // Logged outside the monitor: the rebuild log is per membership change, and a blocking appender
    // must not hold the lock every routed key's refresh takes.
    log.info(
      "Ring rebuilt: {} -> {} workers (active={}, warming={}) [{}]",
      previous.live.size(),
      rebuilt.live.size(),
      rebuilt.active.size(),
      rebuilt.warmingNodes.size(),
      truncateNodeIds(rebuilt.nodes)
    );
    return rebuilt;
  }

  /**
   * Reconciles the ring from {@code healthView}'s routable {@code (ACTIVE, WARMING)} topology and
   * returns the combined live node set.
   *
   * @param healthView the current cluster health view; must not be {@code null}
   * @return the combined {@code ACTIVE ∪ WARMING} node set
   */
  public Set<String> rebuildIfPossible(HealthView healthView) {
    return reconcile(healthView).live;
  }

  private static String truncateNodeIds(String[] nodes) {
    int shown = Math.min(nodes.length, REBUILD_LOG_MAX_NODE_IDS);
    String joined = String.join(", ", Arrays.asList(nodes).subList(0, shown));
    return nodes.length > REBUILD_LOG_MAX_NODE_IDS ? joined + ", ..." : joined;
  }

  /** Returns the unmodifiable set of all routable ({@code ACTIVE ∪ WARMING}) physical node IDs. */
  public Set<String> getNodes() {
    return state().live;
  }

  /** Returns the unmodifiable set of {@link WorkerState#ACTIVE} physical node IDs. */
  public Set<String> getActiveNodes() {
    return state().active;
  }

  /** Returns the unmodifiable set of {@link WorkerState#WARMING} physical node IDs. */
  public Set<String> getWarmingNodes() {
    return state().warmingNodes;
  }

  private static int slotFor(int[] hashes, int hash) {
    int slot = Arrays.binarySearch(hashes, hash);
    if (slot >= 0) {
      return slot;
    }
    slot = ~slot;
    return slot == hashes.length ? 0 : slot;
  }

  /**
   * Compute a 32-bit ring position for the given key. The full string is hashed with the 64-bit
   * FNV-1a seed and then folded to 32 bits, so two keys that collide in
   * {@link String#hashCode()} still land on different ring positions; a cached 32-bit hash would
   * hand both to the same Worker for the whole life of the ring.
   *
   * @param key the string to hash; must not be {@code null}
   * @return the hash value (may be negative)
   */
  private static int hash(String key) {
    return Long.hashCode(Hashes.mix64(key));
  }
}
