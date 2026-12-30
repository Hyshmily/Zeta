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
package io.github.hyshmily.zeta.worker.snapshot;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.autoconfigure.ZetaClusterProperties;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.DecisionSink;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Rate-limited predictive hotspot replayer backed by {@code workerSweepScheduler}.
 *
 * <p>Emits one tenant's snapshot entries on a fixed {@value #TICK_MS}ms tick with exact integer
 * tenths accumulation so low rates spread smoothly across ticks without floating-point drift. At
 * most one replay runs per tenant at a time, organic HOT seats are never evicted, and optional
 * {@code clusterNodes} filtering reuses {@link ConsistentHashRing} with
 * {@link ZetaClusterProperties#RING_VIRTUAL_NODES} by default.
 */
@Internal
@Slf4j
public final class HotspotReplayer {

  /** Fixed scheduler tick cadence in milliseconds. */
  public static final long TICK_MS = 100L;

  /** Number of ticks per second derived from {@link #TICK_MS}. */
  private static final long TICKS_PER_SECOND = 1_000L / TICK_MS;

  /** Replay option validation bounds shared by configuration and HTTP overrides. */
  public static final int MIN_RATE = HotspotSnapshot.MIN_RATE;
  public static final int MAX_RATE = HotspotSnapshot.MAX_RATE;
  public static final int MIN_ENTRIES = HotspotSnapshot.MIN_ENTRIES;
  public static final int MAX_ENTRIES = HotspotSnapshot.MAX_ENTRIES;
  public static final long MIN_HOLD_MS = HotspotSnapshot.MIN_HOLD_MS;
  public static final long MAX_HOLD_MS = HotspotSnapshot.MAX_HOLD_MS;
  public static final int MAX_VIRTUAL_NODES = 4_096;
  public static final long FUTURE_SKEW_WARN_MS = 60_000L;

  private static final int MIN_SCANNED_PER_TICK = 1_024;

  private final AtomicReference<@Nullable ActiveReplay> active = new AtomicReference<>();
  private final AtomicBoolean startupLoaded = new AtomicBoolean();
  private final AtomicLong sequence = new AtomicLong();
  private final ScheduledExecutorService scheduler;
  private final Predicate<String> hasSubscriber;
  private final WorkerDetectionMetrics metrics;
  private final IntSupplier activeSessionCount;
  private final BooleanSupplier activeSupplier;
  private final HotspotSnapshot.Settings snap;
  private final DecisionSink dispatcher;
  private final HotKeyRegistry registry;
  private final SnapshotStore store;
  private final RuleResolver rules;
  private final String workerId;
  private final int maxHotKeys;
  private final String appName;

  @GuardedBy("this")
  private @Nullable PendingStartup pendingStartup;

  private volatile @Nullable ReplaySummary lastSummary;

  private record PendingStartup(List<String> keys, long deadlineWallMs, int totalCandidates, int capacitySkipped) {}

  private record SkipCounts(int totalCandidates, int filtered, int unsubscribed, int unowned, int capacitySkipped) {}

  /** Optional per-request replay overrides; {@code null} fields inherit tenant defaults. */
  @Internal
  public record ReplayOptions(
    @Nullable String pattern,
    @Nullable Integer keysPerSecond,
    @Nullable Long maxAgeMs,
    @Nullable Long holdMs,
    @Nullable Integer maxEntries,
    @Nullable List<String> clusterNodes,
    @Nullable Integer virtualNodes
  ) {
    public static final ReplayOptions DEFAULTS = new ReplayOptions(null, null, null, null, null, null, null);

    /** Parses optional replay override fields from an untyped JSON object payload. */
    public static ReplayOptions fromPayload(@Nullable Map<String, Object> payload) {
      if (payload == null) {
        return DEFAULTS;
      }
      return new ReplayOptions(
        stringOption(payload, "pattern"),
        integerOption(payload, "keysPerSecond"),
        longOption(payload, "maxAgeMs"),
        longOption(payload, "holdMs"),
        integerOption(payload, "maxEntries"),
        stringListOption(payload, "clusterNodes"),
        integerOption(payload, "virtualNodes")
      );
    }

    private static @Nullable String stringOption(Map<String, Object> payload, String key) {
      Object raw = payload.get(key);
      if (raw == null) {
        return null;
      }
      if (raw instanceof String text) {
        return text;
      }
      throw new IllegalArgumentException("payload." + key + " must be a string");
    }

    private static @Nullable Integer integerOption(Map<String, Object> payload, String key) {
      Long value = longOption(payload, key);
      if (value == null) {
        return null;
      }
      if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE) {
        throw new IllegalArgumentException("payload." + key + " is out of integer range");
      }
      return value.intValue();
    }

    private static @Nullable Long longOption(Map<String, Object> payload, String key) {
      Object raw = payload.get(key);
      if (raw == null) {
        return null;
      }
      if (raw instanceof Byte || raw instanceof Short || raw instanceof Integer || raw instanceof Long) {
        return ((Number) raw).longValue();
      }
      if (raw instanceof String text && !text.isBlank()) {
        try {
          return Long.parseLong(text.trim());
        } catch (NumberFormatException e) {
          throw new IllegalArgumentException("payload." + key + " must be an integer", e);
        }
      }
      throw new IllegalArgumentException("payload." + key + " must be an integer");
    }

    private static @Nullable List<String> stringListOption(Map<String, Object> payload, String key) {
      Object raw = payload.get(key);
      if (raw == null) {
        return null;
      }
      if (!(raw instanceof List<?> items)) {
        throw new IllegalArgumentException("payload." + key + " must be a list of strings");
      }
      List<String> result = new ArrayList<>(items.size());
      for (Object item : items) {
        if (!(item instanceof String text) || text.isBlank()) {
          throw new IllegalArgumentException("payload." + key + " must contain only non-blank strings");
        }
        result.add(text.trim());
      }
      return result;
    }
  }

  /** Summary returned synchronously when a replay starts. */
  @Internal
  public record StartResult(
    String id,
    boolean started,
    int queued,
    int filtered,
    int unsubscribed,
    int unowned,
    int capacitySkipped,
    int keysPerSecond,
    long holdMs,
    long maxAgeMs
  ) {}

  /** Terminal or active replay progress snapshot containing counts only (no raw keys). */
  @Internal
  public record ReplaySummary(
    String id,
    String state,
    String reason,
    int totalCandidates,
    int promoted,
    int alreadyHot,
    int unowned,
    int filtered,
    int unsubscribed,
    int capacity,
    int stale,
    long startedAtMs,
    long finishedAtMs
  ) {}

  public HotspotReplayer(
    String workerId,
    String appName,
    RuleResolver rules,
    HotKeyRegistry registry,
    DecisionSink dispatcher,
    WorkerDetectionMetrics metrics,
    ScheduledExecutorService scheduler,
    SnapshotStore store,
    IntSupplier activeSessionCount,
    BooleanSupplier activeSupplier,
    int maxHotKeys,
    HotspotSnapshot.Settings snapshotSettings
  ) {
    this(
      workerId,
      appName,
      rules,
      registry,
      dispatcher,
      metrics,
      scheduler,
      store,
      activeSessionCount,
      key -> true,
      activeSupplier,
      maxHotKeys,
      snapshotSettings
    );
  }

  public HotspotReplayer(
    String workerId,
    String appName,
    RuleResolver rules,
    HotKeyRegistry registry,
    DecisionSink dispatcher,
    WorkerDetectionMetrics metrics,
    ScheduledExecutorService scheduler,
    SnapshotStore store,
    IntSupplier activeSessionCount,
    Predicate<String> hasSubscriber,
    BooleanSupplier activeSupplier,
    int maxHotKeys,
    HotspotSnapshot.Settings snapshotSettings
  ) {
    this.snap = snapshotSettings;
    this.rules = rules;
    this.store = store;
    this.appName = appName;
    this.metrics = metrics;
    this.workerId = workerId;
    this.registry = registry;
    this.scheduler = scheduler;
    this.dispatcher = dispatcher;
    this.maxHotKeys = maxHotKeys;
    this.hasSubscriber = hasSubscriber;
    this.activeSupplier = activeSupplier;
    this.activeSessionCount = activeSessionCount;
  }

  /** Returns the owning tenant's snapshot store. */
  public SnapshotStore store() {
    return store;
  }

  /** Returns the validated snapshot settings for this tenant. */
  public HotspotSnapshot.Settings settings() {
    return snap;
  }

  /**
   * Loads the startup snapshot at most once when {@code replayOnStartup} is enabled, replays keys
   * covered by active subscriptions, and retains unmatched keys (within {@code maxAge}) so
   * staggered service startups replay as matching sessions connect or widen.
   */
  public boolean triggerStartupReplayIfReady() {
    if (!snap.replayOnStartup() || !activeSupplier.getAsBoolean() || activeSessionCount.getAsInt() <= 0) {
      return false;
    }
    if (startupLoaded.compareAndSet(false, true)) {
      return loadAndStartStartupReplay();
    }
    return triggerPendingStartupIfReady();
  }

  private boolean loadAndStartStartupReplay() {
    try {
      HotspotSnapshot snapshot = store.readFromFile(MAX_ENTRIES);
      if (snapshot == null || snapshot.entries().isEmpty()) {
        log.debug("No startup snapshot entries found for tenant '{}'", appName);
        return false;
      }

      int rate = resolveRate(null);
      long holdMs = resolveHoldMs(null);
      long maxAgeMs = resolveMaxAgeMs(null);
      int maxEntries = Math.min(resolveMaxEntries(null), maxHotKeys);
      long nowWall = TimeSource.currentTimeMillis();
      long ageMs = Math.max(0L, nowWall - snapshot.exportedAtMs());
      int totalCandidates = snapshot.entries().size();
      if (ageMs > maxAgeMs) {
        rejectStale(nextReplayId(), totalCandidates, nowWall);
        return false;
      }

      List<String> ready = new ArrayList<>();
      List<String> waiting = new ArrayList<>();
      int capacitySkipped = 0;
      for (HotspotSnapshot.Entry entry : snapshot.entries()) {
        if (ready.size() + waiting.size() >= maxEntries) {
          capacitySkipped++;
          continue;
        }
        String key = entry.key();
        if (hasSubscriber.test(key)) {
          ready.add(key);
        } else {
          waiting.add(key);
        }
      }
      metrics.countReplaySkipped(WorkerDetectionMetrics.ReplaySkipReason.CAPACITY, capacitySkipped);

      long deadlineWallMs =
        snapshot.exportedAtMs() > Long.MAX_VALUE - maxAgeMs ? Long.MAX_VALUE : snapshot.exportedAtMs() + maxAgeMs;
      synchronized (this) {
        pendingStartup = waiting.isEmpty()
          ? null
          : new PendingStartup(List.copyOf(waiting), deadlineWallMs, totalCandidates, capacitySkipped);
      }
      if (ready.isEmpty()) {
        return false;
      }
      return launchReplay(
        nextReplayId(),
        List.copyOf(ready),
        rate,
        holdMs,
        maxAgeMs,
        new SkipCounts(totalCandidates, 0, 0, 0, capacitySkipped),
        nowWall
      ).started();
    } catch (RuntimeException e) {
      log.warn("Startup hotspot replay skipped for tenant '{}': {}", appName, e.getMessage());
      return false;
    }
  }

  private boolean triggerPendingStartupIfReady() {
    if (!activeSupplier.getAsBoolean() || activeSessionCount.getAsInt() <= 0 || active.get() != null) {
      return false;
    }

    List<String> ready = new ArrayList<>();
    PendingStartup current;
    long nowWall = TimeSource.currentTimeMillis();
    synchronized (this) {
      current = pendingStartup;
      if (current == null) {
        return false;
      }
      if (nowWall > current.deadlineWallMs()) {
        int expired = current.keys().size();
        pendingStartup = null;
        metrics.countReplaySkipped(WorkerDetectionMetrics.ReplaySkipReason.STALE, expired);
        return false;
      }
      List<String> stillWaiting = new ArrayList<>();
      for (String key : current.keys()) {
        if (hasSubscriber.test(key)) {
          ready.add(key);
        } else {
          stillWaiting.add(key);
        }
      }
      if (ready.isEmpty()) {
        return false;
      }
      pendingStartup = stillWaiting.isEmpty()
        ? null
        : new PendingStartup(
            List.copyOf(stillWaiting),
            current.deadlineWallMs(),
            current.totalCandidates(),
            current.capacitySkipped()
          );
    }

    try {
      return launchReplay(
        nextReplayId(),
        List.copyOf(ready),
        resolveRate(null),
        resolveHoldMs(null),
        resolveMaxAgeMs(null),
        new SkipCounts(current.totalCandidates(), 0, 0, 0, current.capacitySkipped()),
        nowWall
      ).started();
    } catch (RuntimeException e) {
      synchronized (this) {
        if (pendingStartup == null) {
          pendingStartup = current;
        }
      }
      log.warn("Pending startup hotspot replay skipped for tenant '{}': {}", appName, e.getMessage());
      return false;
    }
  }

  /** Validates {@code options} and {@code snapshot}, filters candidates, and schedules paced replay. */
  public StartResult startReplay(HotspotSnapshot snapshot, ReplayOptions options) {
    int rate = resolveRate(options.keysPerSecond());
    long holdMs = resolveHoldMs(options.holdMs());
    long maxAgeMs = resolveMaxAgeMs(options.maxAgeMs());
    int maxEntries = Math.min(resolveMaxEntries(options.maxEntries()), maxHotKeys);
    Predicate<String> patternMatcher = compilePattern(options.pattern());
    ConsistentHashRing ring = buildRing(options.clusterNodes(), options.virtualNodes());

    if (!activeSupplier.getAsBoolean()) {
      throw new IllegalStateException("Worker is not active for tenant '" + appName + "'");
    }
    if (activeSessionCount.getAsInt() <= 0) {
      throw new IllegalStateException("No active App sessions connected for tenant '" + appName + "'");
    }
    if (active.get() != null) {
      throw new IllegalStateException("A hotspot replay is already active for tenant '" + appName + "'");
    }

    long nowWall = TimeSource.currentTimeMillis();
    long skewMs = snapshot.exportedAtMs() - nowWall;
    if (skewMs > FUTURE_SKEW_WARN_MS) {
      log.warn("Snapshot exportedAtMs is {}ms in the future (possible NTP skew) for tenant '{}'", skewMs, appName);
    }

    String id = nextReplayId();
    int totalCandidates = snapshot.entries().size();
    long ageMs = Math.max(0L, nowWall - snapshot.exportedAtMs());
    if (ageMs > maxAgeMs) {
      rejectStale(id, totalCandidates, nowWall);
      throw new IllegalStateException("Snapshot is stale (ageMs=" + ageMs + ", maxAgeMs=" + maxAgeMs + ")");
    }

    int filtered = 0;
    int unowned = 0;
    int unsubscribed = 0;
    int capacitySkipped = 0;
    List<String> keys = new ArrayList<>(Math.min(totalCandidates, maxEntries));
    for (HotspotSnapshot.Entry entry : snapshot.entries()) {
      String key = entry.key();
      if (patternMatcher != null && !patternMatcher.test(key)) {
        filtered++;
        continue;
      }
      if (ring != null && !workerId.equals(ring.locateNode(key))) {
        unowned++;
        continue;
      }
      if (!hasSubscriber.test(key)) {
        unsubscribed++;
        continue;
      }
      if (keys.size() >= maxEntries) {
        capacitySkipped++;
        continue;
      }
      keys.add(key);
    }

    metrics.countReplaySkipped(WorkerDetectionMetrics.ReplaySkipReason.FILTERED, filtered);
    metrics.countReplaySkipped(WorkerDetectionMetrics.ReplaySkipReason.UNSUBSCRIBED, unsubscribed);
    metrics.countReplaySkipped(WorkerDetectionMetrics.ReplaySkipReason.UNOWNED, unowned);
    metrics.countReplaySkipped(WorkerDetectionMetrics.ReplaySkipReason.CAPACITY, capacitySkipped);

    SkipCounts counts = new SkipCounts(totalCandidates, filtered, unsubscribed, unowned, capacitySkipped);
    if (keys.isEmpty()) {
      lastSummary = new ReplaySummary(
        id,
        "completed",
        "empty",
        totalCandidates,
        0,
        0,
        unowned,
        filtered,
        unsubscribed,
        capacitySkipped,
        0,
        nowWall,
        nowWall
      );
      return new StartResult(id, false, 0, filtered, unsubscribed, unowned, capacitySkipped, rate, holdMs, maxAgeMs);
    }

    return launchReplay(id, List.copyOf(keys), rate, holdMs, maxAgeMs, counts, nowWall);
  }

  private String nextReplayId() {
    return "replay-" + sequence.incrementAndGet();
  }

  private void rejectStale(String id, int totalCandidates, long nowWall) {
    metrics.countReplaySkipped(WorkerDetectionMetrics.ReplaySkipReason.STALE, totalCandidates);
    lastSummary = new ReplaySummary(
      id,
      "rejected",
      "stale",
      totalCandidates,
      0,
      0,
      0,
      0,
      0,
      0,
      totalCandidates,
      nowWall,
      nowWall
    );
  }

  private StartResult launchReplay(
    String id,
    List<String> keys,
    int rate,
    long holdMs,
    long maxAgeMs,
    SkipCounts counts,
    long nowWall
  ) {
    ActiveReplay run = new ActiveReplay(id, keys, rate, holdMs, counts, nowWall);
    if (!active.compareAndSet(null, run)) {
      throw new IllegalStateException("A hotspot replay is already active for tenant '" + appName + "'");
    }
    try {
      ScheduledFuture<?> future = scheduler.scheduleAtFixedRate(run::tick, 0L, TICK_MS, TimeUnit.MILLISECONDS);
      run.assignFuture(future);
    } catch (RejectedExecutionException e) {
      active.compareAndSet(run, null);
      lastSummary = run.finish("stopped", "scheduler_rejected");
      throw new IllegalStateException("Replay scheduler rejected task for tenant '" + appName + "'", e);
    }
    return new StartResult(
      id,
      true,
      keys.size(),
      counts.filtered(),
      counts.unsubscribed(),
      counts.unowned(),
      counts.capacitySkipped(),
      rate,
      holdMs,
      maxAgeMs
    );
  }

  /** Cancels the currently active replay, if any. */
  public boolean cancel() {
    ActiveReplay run = active.getAndSet(null);
    if (run == null) {
      return false;
    }
    lastSummary = run.finish("cancelled", "cancelled");
    return true;
  }

  /** Returns whether a replay is currently running. */
  public boolean isActive() {
    return active.get() != null;
  }

  /** Returns remaining queued keys in the active replay, or {@code 0} when idle. */
  public int queued() {
    ActiveReplay run = active.get();
    return run == null ? 0 : run.remaining();
  }

  /** Returns the active replay summary if running, otherwise the most recent terminal summary. */
  public @Nullable ReplaySummary status() {
    ActiveReplay run = active.get();
    return run != null ? run.snapshot() : lastSummary;
  }

  private int resolveRate(@Nullable Integer requested) {
    int rate = requested != null ? requested : snap.replayRate();
    checkBounds(rate, MIN_RATE, MAX_RATE, "keysPerSecond");
    return rate;
  }

  private long resolveHoldMs(@Nullable Long requested) {
    long holdMs = requested != null ? requested : snap.replayHoldMs();
    checkBounds(holdMs, MIN_HOLD_MS, MAX_HOLD_MS, "holdMs");
    return holdMs;
  }

  private long resolveMaxAgeMs(@Nullable Long requested) {
    long maxAgeMs = requested != null ? requested : snap.maxAgeMs();
    if (maxAgeMs < 0L) {
      throw new IllegalArgumentException("maxAgeMs must be >= 0, got " + maxAgeMs);
    }
    return maxAgeMs;
  }

  private int resolveMaxEntries(@Nullable Integer requested) {
    int max = requested != null ? requested : snap.maxEntries();
    checkBounds(max, MIN_ENTRIES, MAX_ENTRIES, "maxEntries");
    return max;
  }

  private static void checkBounds(long value, long min, long max, String name) {
    if (value < min || value > max) {
      throw new IllegalArgumentException(name + " must be in [" + min + ", " + max + "], got " + value);
    }
  }

  private static @Nullable Predicate<String> compilePattern(@Nullable String rawMatch) {
    if (rawMatch == null) {
      return null;
    }
    MatchType.Parsed parsed;
    try {
      parsed = MatchType.parse(rawMatch);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid replay pattern: " + e.getMessage(), e);
    }
    return switch (parsed.type()) {
      case EXACT -> parsed.pattern()::equals;
      case PREFIX -> key -> key.startsWith(parsed.pattern());
      case REGEX -> {
        try {
          Pattern compiled = Pattern.compile(parsed.pattern());
          yield key -> compiled.matcher(key).matches();
        } catch (PatternSyntaxException e) {
          throw new IllegalArgumentException("Invalid replay regex pattern: " + e.getDescription(), e);
        }
      }
    };
  }

  private static @Nullable ConsistentHashRing buildRing(
    @Nullable List<String> clusterNodes,
    @Nullable Integer virtualNodes
  ) {
    if (clusterNodes == null || clusterNodes.isEmpty()) {
      return null;
    }
    int vnodes = virtualNodes != null ? virtualNodes : ZetaClusterProperties.RING_VIRTUAL_NODES;
    checkBounds(vnodes, 1, MAX_VIRTUAL_NODES, "virtualNodes");
    Set<String> nodes = new HashSet<>(clusterNodes.size());
    for (String node : clusterNodes) {
      if (node == null || node.isBlank()) {
        throw new IllegalArgumentException("clusterNodes must not contain null or blank entries");
      }
      nodes.add(node.trim());
    }
    ConsistentHashRing ring = new ConsistentHashRing(vnodes);
    ring.rebuild(nodes);
    return ring;
  }

  private final class ActiveReplay {

    private final SkipCounts initialCounts;
    private final List<String> keys;
    private final long startedAtMs;
    private final long holdMs;
    private final String id;
    private final int rate;

    @GuardedBy("this")
    private @Nullable ScheduledFuture<?> future;

    @GuardedBy("this")
    private boolean finished;

    @GuardedBy("this")
    private long tokenTenths;

    @GuardedBy("this")
    private int capacitySkipped;

    @GuardedBy("this")
    private int unsubscribed;

    @GuardedBy("this")
    private int alreadyHot;

    @GuardedBy("this")
    private int nextIndex;

    @GuardedBy("this")
    private int promoted;

    private ActiveReplay(
      String id,
      List<String> keys,
      int rate,
      long holdMs,
      SkipCounts initialCounts,
      long startedAtMs
    ) {
      this.id = id;
      this.keys = keys;
      this.rate = rate;
      this.holdMs = holdMs;
      this.initialCounts = initialCounts;
      this.startedAtMs = startedAtMs;
    }

    synchronized void assignFuture(ScheduledFuture<?> scheduled) {
      if (finished) {
        scheduled.cancel(false);
        return;
      }
      this.future = scheduled;
    }

    synchronized int remaining() {
      return finished ? 0 : Math.max(0, keys.size() - nextIndex);
    }

    synchronized ReplaySummary snapshot() {
      return toSummary(finished ? "completed" : "running", finished ? "completed" : "in_progress", 0L);
    }

    void tick() {
      if (!activeSupplier.getAsBoolean()) {
        stop("stopped", "not_active");
        return;
      }
      if (activeSessionCount.getAsInt() <= 0) {
        stop("stopped", "no_sessions");
        return;
      }

      boolean done;
      synchronized (this) {
        if (finished) {
          return;
        }
        tokenTenths += rate;
        int budget = (int) (tokenTenths / TICKS_PER_SECOND);
        tokenTenths %= TICKS_PER_SECOND;
        int scanCap = Math.max(budget, MIN_SCANNED_PER_TICK);
        int scanned = 0;

        while (budget > 0 && scanned < scanCap && nextIndex < keys.size()) {
          String key = keys.get(nextIndex++);
          scanned++;
          if (!hasSubscriber.test(key)) {
            unsubscribed++;
            metrics.countReplaySkipped(WorkerDetectionMetrics.ReplaySkipReason.UNSUBSCRIBED, 1L);
            continue;
          }
          if (registry.isHot(key)) {
            alreadyHot++;
            metrics.countReplaySkipped(WorkerDetectionMetrics.ReplaySkipReason.ALREADY_HOT, 1L);
            continue;
          }
          RuleBinding binding = rules.resolveBinding(key);
          HE entry = registry.promoteReplay(key, binding, holdMs);
          if (entry == null) {
            if (registry.isHot(key)) {
              alreadyHot++;
              metrics.countReplaySkipped(WorkerDetectionMetrics.ReplaySkipReason.ALREADY_HOT, 1L);
            } else {
              capacitySkipped++;
              metrics.countReplaySkipped(WorkerDetectionMetrics.ReplaySkipReason.CAPACITY, 1L);
            }
            continue;
          }
          dispatcher.submit(entry);
          metrics.countReplayPromoted();
          promoted++;
          budget--;
        }

        done = nextIndex >= keys.size();
      }

      if (done) {
        stop("completed", "completed");
      }
    }

    private void stop(String state, String reason) {
      if (active.compareAndSet(this, null)) {
        lastSummary = finish(state, reason);
        if ("completed".equals(reason)) {
          triggerPendingStartupIfReady();
        }
      }
    }

    synchronized ReplaySummary finish(String state, String reason) {
      finished = true;
      ScheduledFuture<?> scheduled = future;
      future = null;
      if (scheduled != null) {
        scheduled.cancel(false);
      }
      return toSummary(state, reason, TimeSource.currentTimeMillis());
    }

    @GuardedBy("this")
    private ReplaySummary toSummary(String state, String reason, long finishedAtMs) {
      return new ReplaySummary(
        id,
        state,
        reason,
        initialCounts.totalCandidates(),
        promoted,
        alreadyHot,
        initialCounts.unowned(),
        initialCounts.filtered(),
        initialCounts.unsubscribed() + unsubscribed,
        initialCounts.capacitySkipped() + capacitySkipped,
        0,
        startedAtMs,
        finishedAtMs
      );
    }
  }
}
