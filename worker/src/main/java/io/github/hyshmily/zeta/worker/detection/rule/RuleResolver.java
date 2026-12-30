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
package io.github.hyshmily.zeta.worker.detection.rule;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingTarget;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Resolves active and shadow rules against an atomically swappable {@link RuleSet} snapshot, caches
 * per-key pattern resolutions, and serializes live reloads and runtime shadow mutations
 * ({@link #upsert}, {@link #promote}, {@link #discard}).
 *
 * <p>Active rules and shadow rules each own an immutable {@link MatchIndex}; when no shadow rules
 * exist, no shadow index is allocated. Effective {@code EXACT} keys are indexed directly and bypass
 * the match cache. Reloads publish a new immutable {@link View}, reuse matching traffic windows and
 * surge trackers across edits and mode flips, and reset counters whenever a rule switches between
 * {@link HotKeyRule.Mode#ACTIVE} and {@link HotKeyRule.Mode#SHADOW}. Runtime mutations mark the
 * published snapshot as a non-persisted override ({@code persisted=false}) until the next file
 * reload clears the flag.
 *
 * <p>design decisions: worker detection
 */
@Slf4j
public class RuleResolver {

  /**
   * Validation boundary translating an external payload into a {@link HotKeyRule} at {@code order}.
   * Implemented by the configuration layer so {@code detection} stays acyclic with {@code config}.
   */
  @Internal
  @FunctionalInterface
  public interface RuleCompiler {
    HotKeyRule compile(Map<String, Object> payload, int order);
  }

  /** Outcome of one runtime rule mutation ({@code upsert}, {@code promote}, or {@code discard}). */
  @Internal
  public record MutationResult(
    boolean changed,
    String ruleId,
    HotKeyRule.Mode mode,
    List<String> replacedActiveRuleIds,
    String rulesHash,
    int rulesCount,
    long reloads,
    boolean runtimeOverride,
    boolean persisted
  ) {}

  /** Floor for each match cache, so a tiny HOT capacity still gets a usable cache. */
  private static final int MIN_CACHE_SIZE = 1_024;

  private static final long MIN_SURGE_TRACKER_ENTRIES = 10_000L;

  /** Sentinel cached in the shadow match cache for keys governed by an active rule. */
  private static final RuleBinding NO_SHADOW = new RuleBinding(
    new HotKeyRule("__no_shadow__", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 1L, 0L, 0L, 1_000L, null)
  );

  private final AtomicLong reloadCount = new AtomicLong();
  private final @Nullable Consumer<RuleSet> onReload;
  private final @Nullable ShadowTracker shadowTracker;
  private final @Nullable WindowGeometry window;
  private final Object reloadLock = new Object();
  private final WorkerDetectionMetrics metrics;
  private final long maxSurgeEntries;
  private final int maxActiveHotKeys;

  private volatile @Nullable CoolingTarget coolingTarget;
  private volatile boolean runtimeOverride;
  private volatile View snapshot;

  /**
   * Builds the immutable indexes over the configured rule set and registers its per-rule meters.
   *
   * @param ruleSet          the configured rule set
   * @param maxActiveHotKeys the HOT capacity, for sizing the match cache
   * @param metrics          detection meters (a meter-less instance is a no-op)
   */
  public RuleResolver(RuleSet ruleSet, int maxActiveHotKeys, WorkerDetectionMetrics metrics) {
    this(ruleSet, maxActiveHotKeys, metrics, null, null, 0L);
  }

  /**
   * Builds the immutable indexes with optional share/surge window geometry and reload callback.
   *
   * @param ruleSet          the initial rule set
   * @param maxActiveHotKeys the HOT capacity, for sizing the match cache
   * @param metrics          detection meters (a meter-less instance is a no-op)
   * @param window           aligned window geometry; required when any rule configures {@code hotShare} or {@code surgeRatio}
   * @param onReload         optional lightweight callback invoked on the reloading thread after
   *                         each published reload, serialized with reloads
   */
  public RuleResolver(
    RuleSet ruleSet,
    int maxActiveHotKeys,
    WorkerDetectionMetrics metrics,
    @Nullable WindowGeometry window,
    @Nullable Consumer<RuleSet> onReload
  ) {
    this(ruleSet, maxActiveHotKeys, metrics, window, onReload, 0L);
  }

  /**
   * Builds the immutable indexes with explicit tracked-key cap for bounded {@link SurgeTracker}
   * allocation.
   */
  public RuleResolver(
    RuleSet ruleSet,
    int maxActiveHotKeys,
    WorkerDetectionMetrics metrics,
    @Nullable WindowGeometry window,
    @Nullable Consumer<RuleSet> onReload,
    long maxTrackedKeys
  ) {
    this(ruleSet, maxActiveHotKeys, metrics, window, onReload, maxTrackedKeys, null);
  }

  /**
   * Builds the immutable indexes with explicit tracked-key cap and optional constructor-injected
   * {@link ShadowTracker}.
   */
  public RuleResolver(
    RuleSet ruleSet,
    int maxActiveHotKeys,
    WorkerDetectionMetrics metrics,
    @Nullable WindowGeometry window,
    @Nullable Consumer<RuleSet> onReload,
    long maxTrackedKeys,
    @Nullable ShadowTracker shadowTracker
  ) {
    this.metrics = metrics;
    this.window = window;
    this.onReload = onReload;
    this.shadowTracker = shadowTracker;
    this.maxActiveHotKeys = maxActiveHotKeys;
    this.maxSurgeEntries =
      maxTrackedKeys > 0L ? maxTrackedKeys : Math.max(MIN_SURGE_TRACKER_ENTRIES, 4L * maxActiveHotKeys);
    View initial = buildView(ruleSet, null);
    warnUnreachableShadows(ruleSet);
    for (RuleBinding binding : initial.bindings) {
      bindNewBinding(binding);
    }
    this.snapshot = initial;
  }

  /**
   * Attaches the owning tenant's {@link CoolingTarget} to the active bindings and every future
   * reloaded snapshot so a shared {@code CoolingScheduler} routes due entries without extra fields
   * on {@code HE}.
   */
  public void attachCoolingTarget(CoolingTarget coolingTarget) {
    synchronized (reloadLock) {
      this.coolingTarget = coolingTarget;
      for (RuleBinding binding : snapshot.bindings) {
        binding.attachCoolingTarget(coolingTarget);
      }
    }
  }

  /**
   * Atomically publishes {@code newRuleSet} as a non-override reload if its fingerprint differs from
   * the active snapshot, clearing {@link #isRuntimeOverride()} even when the hash matches.
   *
   * @param newRuleSet validated candidate rule set
   * @return {@code true} when a new snapshot was published; {@code false} when the hash matched
   */
  public boolean reload(RuleSet newRuleSet) {
    return reload(newRuleSet, false);
  }

  /**
   * Atomically publishes {@code newRuleSet} if its fingerprint differs from the active snapshot.
   *
   * <p>A non-override reload clears {@link #isRuntimeOverride()} even when {@code rulesHash}
   * matches. Counters are reused only when both rule id and {@link HotKeyRule.Mode} stay unchanged;
   * traffic windows and surge trackers are reused whenever {@code (id, type, pattern)} match.
   *
   * @param newRuleSet      validated candidate rule set
   * @param runtimeOverride {@code true} for in-memory Actuator overrides; {@code false} for file reloads
   * @return {@code true} when a new snapshot was published; {@code false} when the hash matched
   */
  public boolean reload(RuleSet newRuleSet, boolean runtimeOverride) {
    synchronized (reloadLock) {
      return reloadLocked(newRuleSet, runtimeOverride);
    }
  }

  /**
   * Inserts a new {@link HotKeyRule.Mode#SHADOW} rule or replaces an existing shadow rule with the
   * same id, preserving its declaration order.
   *
   * @param payload  external rule specification validated via {@code compiler}
   * @param compiler configuration-layer rule compiler
   * @return mutation outcome
   */
  @Internal
  public MutationResult upsert(@Nullable Map<String, Object> payload, RuleCompiler compiler) {
    if (payload == null || payload.isEmpty()) {
      throw new IllegalArgumentException("upsert payload must not be empty");
    }
    synchronized (reloadLock) {
      RuleSet current = snapshot.ruleSet;
      List<HotKeyRule> rules = current.rules();
      HotKeyRule probe = compiler.compile(payload, nextOrder(rules));
      if (!probe.isShadow()) {
        throw new IllegalArgumentException("upsert only accepts SHADOW rules; use promote to activate a rule");
      }
      String id = probe.id();
      if (id.equals(current.defaultRule().id())) {
        throw new IllegalArgumentException("cannot upsert reserved default rule '" + id + "'");
      }

      List<HotKeyRule> updated = new ArrayList<>(rules.size() + 1);
      boolean replaced = false;
      for (HotKeyRule existing : rules) {
        if (existing.id().equals(id)) {
          if (!existing.isShadow()) {
            throw new IllegalArgumentException(
              "cannot overwrite ACTIVE rule '" + id + "' with upsert; use a distinct SHADOW rule id"
            );
          }
          updated.add(probe.withOrder(existing.order()));
          replaced = true;
        } else {
          updated.add(existing);
        }
      }
      if (!replaced) {
        updated.add(probe);
      }

      boolean changed = reloadLocked(RuleSet.of(updated, current.defaultRule()), true);
      return mutationResult(changed, id, probe.mode(), List.of());
    }
  }

  /**
   * Promotes a {@link HotKeyRule.Mode#SHADOW} rule to {@link HotKeyRule.Mode#ACTIVE}, optionally
   * removing any existing active rule with identical {@code (type, pattern)}.
   *
   * @param ruleId                id of the shadow rule to promote
   * @param replaceMatchingActive when {@code true}, remove active rules sharing {@code (type, pattern)}
   * @return mutation outcome listing any replaced active rule ids
   */
  @Internal
  public MutationResult promote(@Nullable String ruleId, boolean replaceMatchingActive) {
    String id = requireRuleId(ruleId);
    synchronized (reloadLock) {
      RuleSet current = snapshot.ruleSet;
      HotKeyRule target = requireExplicitRule(current, id);
      if (!target.isShadow()) {
        throw new IllegalArgumentException("rule '" + id + "' is already ACTIVE");
      }

      List<HotKeyRule> updated = new ArrayList<>(current.rules().size());
      List<String> replacedIds = new ArrayList<>();
      for (HotKeyRule existing : current.rules()) {
        if (existing.id().equals(id)) {
          updated.add(target.withMode(HotKeyRule.Mode.ACTIVE));
        } else if (replaceMatchingActive && !existing.isShadow() && sameMatcher(existing, target)) {
          replacedIds.add(existing.id());
        } else {
          updated.add(existing);
        }
      }

      boolean changed = reloadLocked(RuleSet.of(updated, current.defaultRule()), true);
      return mutationResult(changed, id, HotKeyRule.Mode.ACTIVE, List.copyOf(replacedIds));
    }
  }

  /**
   * Deletes a {@link HotKeyRule.Mode#SHADOW} rule; refuses active and default rules as a guardrail.
   *
   * @param ruleId id of the shadow rule to remove
   * @return mutation outcome
   */
  @Internal
  public MutationResult discard(@Nullable String ruleId) {
    String id = requireRuleId(ruleId);
    synchronized (reloadLock) {
      RuleSet current = snapshot.ruleSet;
      HotKeyRule target = requireExplicitRule(current, id);
      if (!target.isShadow()) {
        throw new IllegalArgumentException("cannot discard ACTIVE rule '" + id + "'");
      }

      List<HotKeyRule> updated = new ArrayList<>(current.rules().size() - 1);
      for (HotKeyRule existing : current.rules()) {
        if (!existing.id().equals(id)) {
          updated.add(existing);
        }
      }

      boolean changed = reloadLocked(RuleSet.of(updated, current.defaultRule()), true);
      return mutationResult(changed, id, HotKeyRule.Mode.SHADOW, List.of());
    }
  }

  @GuardedBy("reloadLock")
  private MutationResult mutationResult(
    boolean changed,
    String ruleId,
    HotKeyRule.Mode mode,
    List<String> replacedActiveRuleIds
  ) {
    return new MutationResult(
      changed,
      ruleId,
      mode,
      replacedActiveRuleIds,
      snapshot.hash,
      snapshot.ruleSet.rules().size(),
      reloadCount.get(),
      runtimeOverride,
      false
    );
  }

  private static String requireRuleId(@Nullable String ruleId) {
    if (ruleId == null || ruleId.isBlank()) {
      throw new IllegalArgumentException("ruleId must not be blank");
    }
    return ruleId.trim();
  }

  private static HotKeyRule requireExplicitRule(RuleSet current, String id) {
    if (id.equals(current.defaultRule().id())) {
      throw new IllegalArgumentException("cannot modify reserved default rule '" + id + "'");
    }
    for (HotKeyRule rule : current.rules()) {
      if (rule.id().equals(id)) {
        return rule;
      }
    }
    throw new IllegalArgumentException("unknown rule: " + id);
  }

  private static int nextOrder(List<HotKeyRule> rules) {
    int max = -1;
    for (HotKeyRule rule : rules) {
      max = Math.max(max, rule.order());
    }
    return max + 1;
  }

  @GuardedBy("reloadLock")
  private boolean reloadLocked(RuleSet newRuleSet, boolean override) {
    View current = this.snapshot;
    if (newRuleSet.hash().equals(current.hash)) {
      if (!override) {
        this.runtimeOverride = false;
      }
      return false;
    }

    View next = buildView(newRuleSet, current.bindingsById);
    warnUnreachableShadows(newRuleSet);
    for (RuleBinding binding : next.bindings) {
      String id = binding.rule().id();
      RuleBinding previous = current.bindingsById.get(id);
      if (previous == null) {
        bindNewBinding(binding);
      } else if (previous.isShadow() != binding.isShadow()) {
        unbindBinding(previous);
        bindNewBinding(binding);
      } else if (previous.trafficWindow() != binding.trafficWindow()) {
        unbindWindow(previous);
        bindWindow(binding);
      }
    }

    this.snapshot = next;
    this.runtimeOverride = override;
    reloadCount.incrementAndGet();
    for (Map.Entry<String, RuleBinding> oldEntry : current.bindingsById.entrySet()) {
      if (!next.bindingsById.containsKey(oldEntry.getKey())) {
        unbindBinding(oldEntry.getValue());
      }
    }
    ShadowTracker tracker = this.shadowTracker;
    if (tracker != null) {
      tracker.evictInvalidated(next);
    }
    if (onReload != null) {
      onReload.accept(newRuleSet);
    }
    return true;
  }

  private void bindNewBinding(RuleBinding binding) {
    binding.bind(metrics);
    bindWindow(binding);
    ShadowTracker tracker = this.shadowTracker;
    if (binding.isShadow() && tracker != null) {
      bindShadowActive(binding, tracker);
    }
  }

  private void bindShadowActive(RuleBinding binding, ShadowTracker tracker) {
    String id = binding.rule().id();
    metrics.shadowActive(id, () -> tracker.activeCount(id));
  }

  private void bindWindow(RuleBinding binding) {
    if (!binding.hasShare()) {
      return;
    }
    String id = binding.rule().id();
    if (binding.isShadow()) {
      metrics.shadowWindowTotal(id, () -> binding.trafficSumAt(TimeSource.monotonicMillis()));
    } else {
      metrics.ruleWindowTotal(id, () -> binding.trafficSumAt(TimeSource.monotonicMillis()));
    }
  }

  private void unbindWindow(RuleBinding binding) {
    String id = binding.rule().id();
    if (binding.isShadow()) {
      metrics.unbindShadowRuleWindow(id);
    } else {
      metrics.unbindRuleWindow(id);
    }
  }

  private void unbindBinding(RuleBinding binding) {
    String id = binding.rule().id();
    if (binding.isShadow()) {
      metrics.unbindShadowRule(id);
    } else {
      metrics.unbindRule(id);
    }
  }

  private static void warnUnreachableShadows(RuleSet ruleSet) {
    List<String> unreachable = ruleSet.unreachableShadowRuleIds();
    if (!unreachable.isEmpty()) {
      log.warn(
        "Shadow rule(s) {} are unreachable due to an earlier SHADOW rule with identical (priority, type, pattern)",
        unreachable
      );
    }
  }

  /** Returns the currently published immutable resolution snapshot. */
  @Internal
  public View current() {
    return snapshot;
  }

  /** Resolves the governing active binding for {@code key}. */
  public RuleBinding resolveBinding(String key) {
    return snapshot.resolveBinding(key);
  }

  /**
   * Resolves the active rule for one report using static {@code hotCount} eligibility and records
   * one match when eligible.
   */
  @Nullable
  public RuleBinding resolveIfEligible(String key, long windowSum) {
    return snapshot.resolveIfEligible(key, windowSum);
  }

  /** Read-only active rule lookup without touching the match cache or match counter. */
  public HotKeyRule resolveRule(String key) {
    return snapshot.resolveRule(key);
  }

  /** Read-only shadow candidate lookup without touching the match cache or match counter. */
  @Nullable
  public RuleBinding resolveShadowReadOnly(String key) {
    return snapshot.resolveShadowReadOnly(key);
  }

  /** @return whether any rule in the snapshot enables {@code hotShare} */
  public boolean hasShareRules() {
    return snapshot.hasShareRules;
  }

  /** @return whether any rule in the snapshot enables {@code surgeRatio} */
  public boolean hasSurgeRules() {
    return snapshot.hasSurgeRules;
  }

  /** @return whether any {@link HotKeyRule.Mode#SHADOW} rule exists in the snapshot */
  public boolean hasShadowRules() {
    return snapshot.hasShadowRules();
  }

  /** @return whether the active snapshot came from an in-memory runtime override */
  public boolean isRuntimeOverride() {
    return runtimeOverride;
  }

  /** @return number of explicit {@link HotKeyRule.Mode#SHADOW} rules in the active snapshot */
  public int shadowRuleCount() {
    return snapshot.shadowBindings.size();
  }

  /** @return shadow bindings in precedence order */
  public List<RuleBinding> shadowBindings() {
    return snapshot.shadowBindings;
  }

  /** @return number of published reloads since construction */
  public long reloadCount() {
    return reloadCount.get();
  }

  /** @return number of explicit non-default rules (active and shadow) in the active snapshot */
  public int ruleCount() {
    return snapshot.ruleSet.rules().size();
  }

  /** @return the active rule set */
  public RuleSet ruleSet() {
    return snapshot.ruleSet;
  }

  /** @return the active promotion floor */
  public long minHotCount() {
    return snapshot.minHotCount;
  }

  /** @return the rule-set fingerprint */
  public String hash() {
    return snapshot.hash;
  }

  /** @return the default binding first, then every active and shadow rule in precedence order */
  public List<RuleBinding> bindings() {
    return snapshot.bindings;
  }

  /**
   * The binding for one rule id, for tests and diagnostics.
   *
   * @param ruleId the rule id
   * @return its binding, or {@code null} when no rule carries that id
   */
  @Nullable
  public RuleBinding binding(String ruleId) {
    return snapshot.bindingsById.get(ruleId);
  }

  private View buildView(RuleSet ruleSet, @Nullable Map<String, RuleBinding> previousById) {
    List<HotKeyRule> allRules = ruleSet.allRules();
    Map<String, RuleBinding> byId = new HashMap<>(allRules.size());
    List<RuleBinding> ordered = new ArrayList<>(allRules.size());
    List<RuleBinding> shadowOrdered = new ArrayList<>();
    boolean activeShare = false;
    boolean activeSurge = false;
    CoolingTarget target = this.coolingTarget;
    for (HotKeyRule rule : allRules) {
      RuleBinding previous = previousById == null ? null : previousById.get(rule.id());
      RuleBinding.RuleCounters counters =
        previous != null && previous.rule().mode() == rule.mode()
          ? previous.counters()
          : new RuleBinding.RuleCounters();
      SliceTotalWindow trafficWindow = null;
      if (rule.hasShare()) {
        if (!rule.isShadow()) {
          activeShare = true;
        }
        trafficWindow = resolveTrafficWindow(rule, previous);
      }
      SurgeTracker surgeTracker = null;
      if (rule.hasSurge()) {
        if (!rule.isShadow()) {
          activeSurge = true;
        }
        surgeTracker = resolveSurgeTracker(rule, previous);
      }
      RuleBinding binding = new RuleBinding(rule, counters, trafficWindow, surgeTracker, target);
      byId.put(rule.id(), binding);
      ordered.add(binding);
      if (rule.isShadow()) {
        shadowOrdered.add(binding);
      }
    }

    List<RuleBinding> bindings = List.copyOf(ordered);
    Map<String, RuleBinding> immutableById = Map.copyOf(byId);
    List<RuleBinding> shadowBindings = List.copyOf(shadowOrdered);
    long cacheSize = Math.max(MIN_CACHE_SIZE, 4L * maxActiveHotKeys);
    long minHotCount = ruleSet.minHotCount();

    MatchIndex activeIndex = buildActiveIndex(ruleSet, bindings.get(0), immutableById, cacheSize);
    MatchIndex shadowIndex = shadowBindings.isEmpty() ? null : buildShadowIndex(ruleSet, immutableById, cacheSize);
    long globalFloor = minHotCount;
    if (activeIndex.exactRules != null) {
      for (RuleBinding exact : activeIndex.exactRules.values()) {
        globalFloor = Math.min(globalFloor, exact.rule().hotCount());
      }
    }
    long warmWalkFloor = globalFloor;
    for (RuleBinding shadowBinding : shadowBindings) {
      warmWalkFloor = Math.min(warmWalkFloor, shadowBinding.rule().hotCount());
    }

    return new View(
      ruleSet,
      bindings,
      shadowBindings,
      immutableById,
      activeIndex,
      shadowIndex,
      minHotCount,
      globalFloor,
      warmWalkFloor,
      activeShare,
      activeSurge,
      ruleSet.hash()
    );
  }

  private static MatchIndex buildActiveIndex(
    RuleSet ruleSet,
    RuleBinding defaultBinding,
    Map<String, RuleBinding> byId,
    long cacheSize
  ) {
    Map<String, RuleBinding> exact = null;
    List<RuleBinding> scan = new ArrayList<>();
    for (HotKeyRule rule : ruleSet.activeRules()) {
      RuleBinding binding = Objects.requireNonNull(byId.get(rule.id()));
      if (rule.type() != MatchType.EXACT) {
        scan.add(binding);
      } else if (ruleSet.resolveActive(rule.pattern()) == rule) {
        if (exact == null) {
          exact = new HashMap<>();
        }
        exact.put(rule.pattern(), binding);
      }
    }
    return MatchIndex.create(exact, scan, defaultBinding, cacheSize);
  }

  private static MatchIndex buildShadowIndex(RuleSet ruleSet, Map<String, RuleBinding> byId, long cacheSize) {
    List<HotKeyRule> candidates = ruleSet.candidateRules();
    int lastNonExactShadow = -1;
    Map<String, RuleBinding> exact = null;
    for (int i = 0; i < candidates.size(); i++) {
      HotKeyRule rule = candidates.get(i);
      if (rule.type() == MatchType.EXACT) {
        if (ruleSet.resolveCandidate(rule.pattern()) == rule) {
          if (exact == null) {
            exact = new HashMap<>();
          }
          exact.put(rule.pattern(), rule.isShadow() ? Objects.requireNonNull(byId.get(rule.id())) : NO_SHADOW);
        }
      } else if (rule.isShadow()) {
        lastNonExactShadow = i;
      }
    }

    List<RuleBinding> scan = new ArrayList<>();
    for (int i = 0; i <= lastNonExactShadow; i++) {
      HotKeyRule rule = candidates.get(i);
      if (rule.type() != MatchType.EXACT) {
        scan.add(Objects.requireNonNull(byId.get(rule.id())));
      }
    }
    return MatchIndex.create(exact, scan, NO_SHADOW, cacheSize);
  }

  private SliceTotalWindow resolveTrafficWindow(HotKeyRule rule, @Nullable RuleBinding previous) {
    if (window == null) {
      throw new IllegalArgumentException(
        "WindowGeometry is required when rule '" + rule.id() + "' configures hotShare"
      );
    }
    if (previous != null && sameMatcher(rule, previous.rule())) {
      SliceTotalWindow existing = previous.trafficWindow();
      if (existing != null) {
        return existing;
      }
    }
    return new SliceTotalWindow(window);
  }

  private SurgeTracker resolveSurgeTracker(HotKeyRule rule, @Nullable RuleBinding previous) {
    if (window == null) {
      throw new IllegalArgumentException(
        "WindowGeometry is required when rule '" + rule.id() + "' configures surgeRatio"
      );
    }
    if (previous != null && sameMatcher(rule, previous.rule())) {
      SurgeTracker existing = previous.surgeTracker();
      if (existing != null) {
        return existing;
      }
    }
    return new SurgeTracker(window, maxSurgeEntries);
  }

  static boolean sameMatcher(HotKeyRule first, HotKeyRule second) {
    return first.type() == second.type() && first.pattern().equals(second.pattern());
  }

  @Nullable
  private static RuleBinding eligible(RuleBinding binding, long windowSum) {
    if (!binding.rule().eligible(windowSum)) {
      return null;
    }
    binding.recordMatch();
    return binding;
  }

  /** Immutable exact-map, ordered scan array, and match cache shared by active and shadow planes. */
  private static final class MatchIndex {

    private final Function<String, RuleBinding> scanLoader = this::scan;
    private final @Nullable Cache<String, RuleBinding> matchCache;
    private final @Nullable Map<String, RuleBinding> exactRules;
    private final RuleBinding[] scanBindings;
    private final RuleBinding fallback;

    private MatchIndex(
      @Nullable Map<String, RuleBinding> exactRules,
      RuleBinding[] scanBindings,
      @Nullable Cache<String, RuleBinding> matchCache,
      RuleBinding fallback
    ) {
      this.fallback = fallback;
      this.exactRules = exactRules;
      this.matchCache = matchCache;
      this.scanBindings = scanBindings;
    }

    private static MatchIndex create(
      @Nullable Map<String, RuleBinding> exact,
      List<RuleBinding> scan,
      RuleBinding fallback,
      long cacheSize
    ) {
      RuleBinding[] scanArray = scan.toArray(RuleBinding[]::new);
      Cache<String, RuleBinding> cache =
        scanArray.length == 0 ? null : Caffeine.newBuilder().maximumSize(cacheSize).build();
      return new MatchIndex(exact == null ? null : Map.copyOf(exact), scanArray, cache, fallback);
    }

    @Nullable
    private RuleBinding exactRule(String key) {
      return exactRules == null ? null : exactRules.get(key);
    }

    private RuleBinding resolve(String key) {
      if (exactRules != null) {
        RuleBinding exact = exactRules.get(key);
        if (exact != null) {
          return exact;
        }
      }
      return matchCache == null ? fallback : matchCache.get(key, scanLoader);
    }

    private RuleBinding resolveReadOnly(String key) {
      RuleBinding exact = exactRules == null ? null : exactRules.get(key);
      return exact != null ? exact : scan(key);
    }

    private RuleBinding scan(String key) {
      for (RuleBinding binding : scanBindings) {
        if (binding.rule().matches(key)) {
          return binding;
        }
      }
      return fallback;
    }
  }

  /** Immutable rule-resolution view captured once per report so reloads never tear a decision. */
  @Internal
  public static final class View {

    private final Map<String, RuleBinding> bindingsById;
    private final @Nullable MatchIndex shadowIndex;
    private final List<RuleBinding> shadowBindings;
    private final List<RuleBinding> bindings;
    private final boolean staticActiveOnly;
    private final MatchIndex activeIndex;
    private final boolean hasShareRules;
    private final boolean hasSurgeRules;
    private final long warmWalkFloor;
    private final long minHotCount;
    private final long globalFloor;
    private final RuleSet ruleSet;
    private final String hash;

    private View(
      RuleSet ruleSet,
      List<RuleBinding> bindings,
      List<RuleBinding> shadowBindings,
      Map<String, RuleBinding> bindingsById,
      MatchIndex activeIndex,
      @Nullable MatchIndex shadowIndex,
      long minHotCount,
      long globalFloor,
      long warmWalkFloor,
      boolean hasShareRules,
      boolean hasSurgeRules,
      String hash
    ) {
      this.hash = hash;
      this.ruleSet = ruleSet;
      this.bindings = bindings;
      this.activeIndex = activeIndex;
      this.shadowIndex = shadowIndex;
      this.globalFloor = globalFloor;
      this.minHotCount = minHotCount;
      this.warmWalkFloor = warmWalkFloor;
      this.bindingsById = bindingsById;
      this.hasShareRules = hasShareRules;
      this.hasSurgeRules = hasSurgeRules;
      this.shadowBindings = shadowBindings;
      this.staticActiveOnly = !hasShareRules && !hasSurgeRules && shadowIndex == null;
    }

    /** @return {@code true} when no active share/surge rules or shadow rules exist in this view */
    public boolean isStaticActiveOnly() {
      return staticActiveOnly;
    }

    /** @return whether any ACTIVE rule in this view enables {@code hotShare} */
    public boolean hasShareRules() {
      return hasShareRules;
    }

    /** @return whether any ACTIVE rule in this view enables {@code surgeRatio} */
    public boolean hasSurgeRules() {
      return hasSurgeRules;
    }

    /** @return smallest promotable window count across ACTIVE exact and non-exact rules */
    public long globalFloor() {
      return globalFloor;
    }

    /** @return smallest promotable window count across ACTIVE and SHADOW rules (including exact) */
    public long warmWalkFloor() {
      return warmWalkFloor;
    }

    /** @return whether any {@link HotKeyRule.Mode#SHADOW} rule exists in this view */
    public boolean hasShadowRules() {
      return shadowIndex != null;
    }

    /** Returns the indexed effective active {@code EXACT} binding for {@code key}, or {@code null}. */
    public @Nullable RuleBinding exactRule(String key) {
      return activeIndex.exactRule(key);
    }

    /** Returns the indexed effective shadow {@code EXACT} binding for {@code key}, or {@code null}. */
    public @Nullable RuleBinding shadowExactRule(String key) {
      if (shadowIndex == null) {
        return null;
      }
      RuleBinding exact = shadowIndex.exactRule(key);
      return exact == NO_SHADOW ? null : exact;
    }

    /** Resolves the governing active binding for {@code key} via exact index, match cache, or scan. */
    public RuleBinding resolveBinding(String key) {
      return activeIndex.resolve(key);
    }

    /**
     * Resolves the candidate shadow binding for {@code key}. Returns {@code null} when no shadow
     * rule exists or when an active rule outranks every matching shadow rule.
     */
    public @Nullable RuleBinding resolveShadow(String key) {
      if (shadowIndex == null) {
        return null;
      }
      RuleBinding resolved = shadowIndex.resolve(key);
      return resolved == NO_SHADOW || !resolved.isShadow() ? null : resolved;
    }

    /** Read-only shadow resolution without touching the match cache or counters. */
    public @Nullable RuleBinding resolveShadowReadOnly(String key) {
      if (shadowIndex == null) {
        return null;
      }
      RuleBinding resolved = shadowIndex.resolveReadOnly(key);
      return resolved == NO_SHADOW || !resolved.isShadow() ? null : resolved;
    }

    /** Resolves the governing active binding using static {@code hotCount} eligibility and counts a match. */
    @Nullable
    public RuleBinding resolveIfEligible(String key, long windowSum) {
      if (windowSum < globalFloor) {
        return null;
      }
      return resolveIfEligible(key, windowSum, exactRule(key));
    }

    /**
     * Resolves the governing active binding using static {@code hotCount} eligibility with a
     * pre-fetched {@link #exactRule(String)} lookup and counts a match when eligible.
     */
    @Nullable
    public RuleBinding resolveIfEligible(String key, long windowSum, @Nullable RuleBinding exact) {
      if (exact != null) {
        return eligible(exact, windowSum);
      }
      if (windowSum < minHotCount) {
        return null;
      }
      RuleBinding binding =
        activeIndex.matchCache == null ? activeIndex.fallback : activeIndex.matchCache.get(key, activeIndex.scanLoader);
      return eligible(binding, windowSum);
    }

    /** Read-only active rule lookup without touching the match cache or match counter. */
    public HotKeyRule resolveRule(String key) {
      return activeIndex.resolveReadOnly(key).rule();
    }

    /** Checks whether {@code binding}'s shadow rule id and matcher remain active in this view. */
    boolean retainsShadowMatcher(RuleBinding binding) {
      RuleBinding current = bindingsById.get(binding.rule().id());
      return current != null && current.isShadow() && sameMatcher(current.rule(), binding.rule());
    }
  }
}
