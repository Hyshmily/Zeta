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
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingTarget;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/**
 * Resolves the rule for a report against an atomically swappable {@link RuleSet} snapshot and
 * caches per-key pattern resolutions.
 *
 * <p>The cache holds resolved bindings for rules that need a pattern scan, default included;
 * effective {@code EXACT} keys are indexed directly and do not enter the cache. Reloads publish a
 * new immutable {@link View} while reusing per-rule-id counters and matching traffic windows so
 * active HOT entries and cumulative meters stay continuous.
 *
 * <p>design decisions: worker detection
 */
public class RuleResolver {

  /** Floor for the match cache, so a tiny HOT capacity still gets a usable cache. */
  private static final int MIN_CACHE_SIZE = 1_024;

  private static final long MIN_SURGE_TRACKER_ENTRIES = 10_000L;

  private final AtomicLong reloadCount = new AtomicLong();
  private final @Nullable Consumer<RuleSet> onReload;
  private final @Nullable WindowGeometry window;
  private final Object reloadLock = new Object();
  private final WorkerDetectionMetrics metrics;
  private final long maxSurgeEntries;
  private final int maxActiveHotKeys;

  private volatile @Nullable CoolingTarget coolingTarget;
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
    this.metrics = metrics;
    this.window = window;
    this.onReload = onReload;
    this.maxActiveHotKeys = maxActiveHotKeys;
    this.maxSurgeEntries =
      maxTrackedKeys > 0L ? maxTrackedKeys : Math.max(MIN_SURGE_TRACKER_ENTRIES, 4L * maxActiveHotKeys);
    View initial = buildView(ruleSet, null);
    for (RuleBinding binding : initial.bindings) {
      binding.bind(metrics);
      bindRuleWindow(binding);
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
   * Atomically publishes {@code newRuleSet} if its fingerprint differs from the active snapshot.
   *
   * <p>Counters are reused for retained rule IDs without re-registering meters. Traffic windows are
   * reused when {@code (id, type, pattern)} is unchanged and both old and new rules enable share
   * mode. Retired rule IDs are unbound from {@link WorkerDetectionMetrics} after publication.
   *
   * @param newRuleSet validated candidate rule set
   * @return {@code true} when a new snapshot was published; {@code false} when the hash matched
   */
  public boolean reload(RuleSet newRuleSet) {
    synchronized (reloadLock) {
      View current = this.snapshot;
      if (newRuleSet.hash().equals(current.hash)) {
        return false;
      }
      View next = buildView(newRuleSet, current.bindingsById);
      for (RuleBinding binding : next.bindings) {
        String id = binding.rule().id();
        RuleBinding previous = current.bindingsById.get(id);
        if (previous == null) {
          binding.bind(metrics);
          bindRuleWindow(binding);
        } else if (previous.trafficWindow() != binding.trafficWindow()) {
          metrics.unbindRuleWindow(id);
          bindRuleWindow(binding);
        }
      }
      this.snapshot = next;
      reloadCount.incrementAndGet();
      for (String oldId : current.bindingsById.keySet()) {
        if (!next.bindingsById.containsKey(oldId)) {
          metrics.unbindRule(oldId);
        }
      }
      if (onReload != null) {
        onReload.accept(newRuleSet);
      }
      return true;
    }
  }

  private void bindRuleWindow(RuleBinding binding) {
    if (binding.hasShare()) {
      metrics.ruleWindowTotal(binding.rule().id(), () -> binding.trafficSumAt(TimeSource.monotonicMillis()));
    }
  }

  /** Returns the currently published immutable resolution snapshot. */
  @Internal
  public View current() {
    return snapshot;
  }

  /** Resolves the governing binding for {@code key}. */
  public RuleBinding resolveBinding(String key) {
    return snapshot.resolveBinding(key);
  }

  /**
   * Resolves the rule for one report using static {@code hotCount} eligibility and records one
   * match when eligible.
   */
  @Nullable
  public RuleBinding resolveIfEligible(String key, long windowSum) {
    return snapshot.resolveIfEligible(key, windowSum);
  }

  /** Read-only rule lookup without touching the match cache or match counter. */
  public HotKeyRule resolveRule(String key) {
    return snapshot.resolveRule(key);
  }

  /** @return whether any rule in the active snapshot enables {@code hotShare} */
  public boolean hasShareRules() {
    return snapshot.hasShareRules;
  }

  /** @return whether any rule in the active snapshot enables {@code surgeRatio} */
  public boolean hasSurgeRules() {
    return snapshot.hasSurgeRules;
  }

  /** @return number of published reloads since construction */
  public long reloadCount() {
    return reloadCount.get();
  }

  /** @return number of explicit non-default rules in the active snapshot */
  public int ruleCount() {
    return snapshot.ruleSet.rules().size();
  }

  /** @return the active rule set */
  public RuleSet ruleSet() {
    return snapshot.ruleSet;
  }

  /** @return the promotion floor */
  public long minHotCount() {
    return snapshot.minHotCount;
  }

  /** @return the rule-set fingerprint */
  public String hash() {
    return snapshot.hash;
  }

  /** @return the default binding first, then every rule in precedence order */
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
    boolean anyShare = false;
    boolean anySurge = false;
    CoolingTarget target = this.coolingTarget;
    for (HotKeyRule rule : allRules) {
      RuleBinding previous = previousById == null ? null : previousById.get(rule.id());
      RuleBinding.RuleCounters counters = previous != null ? previous.counters() : new RuleBinding.RuleCounters();
      SliceTotalWindow trafficWindow = null;
      if (rule.hasShare()) {
        anyShare = true;
        trafficWindow = resolveTrafficWindow(rule, previous);
      }
      SurgeTracker surgeTracker = null;
      if (rule.hasSurge()) {
        anySurge = true;
        surgeTracker = resolveSurgeTracker(rule, previous);
      }
      RuleBinding binding = new RuleBinding(rule, counters, trafficWindow, surgeTracker, target);
      byId.put(rule.id(), binding);
      ordered.add(binding);
    }

    List<RuleBinding> bindings = List.copyOf(ordered);
    long minHotCount = ruleSet.minHotCount();
    long floor = minHotCount;
    Map<String, RuleBinding> exact = null;
    List<RuleBinding> scan = new ArrayList<>();
    for (int i = 1; i < bindings.size(); i++) {
      RuleBinding binding = bindings.get(i);
      HotKeyRule rule = binding.rule();
      if (rule.type() != MatchType.EXACT) {
        scan.add(binding);
      } else if (ruleSet.resolve(rule.pattern()) == rule) {
        if (exact == null) {
          exact = new HashMap<>();
        }
        exact.put(rule.pattern(), binding);
        floor = Math.min(floor, rule.hotCount());
      }
    }
    RuleBinding[] scanBindings = scan.toArray(RuleBinding[]::new);
    long cacheSize = Math.max(MIN_CACHE_SIZE, 4L * maxActiveHotKeys);
    Cache<String, RuleBinding> matchCache =
      scanBindings.length == 0 ? null : Caffeine.newBuilder().maximumSize(cacheSize).build();

    return new View(
      ruleSet,
      bindings,
      Map.copyOf(byId),
      bindings.get(0),
      exact == null ? null : Map.copyOf(exact),
      scanBindings,
      matchCache,
      minHotCount,
      floor,
      anyShare,
      anySurge,
      ruleSet.hash()
    );
  }

  private SliceTotalWindow resolveTrafficWindow(HotKeyRule rule, @Nullable RuleBinding previous) {
    if (window == null) {
      throw new IllegalArgumentException(
        "WindowGeometry is required when rule '" + rule.id() + "' configures hotShare"
      );
    }
    if (previous != null && sameMatcher(rule, previous)) {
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
    if (previous != null && sameMatcher(rule, previous)) {
      SurgeTracker existing = previous.surgeTracker();
      if (existing != null) {
        return existing;
      }
    }
    return new SurgeTracker(window, maxSurgeEntries);
  }

  private static boolean sameMatcher(HotKeyRule rule, RuleBinding previous) {
    return previous.rule().type() == rule.type() && previous.rule().pattern().equals(rule.pattern());
  }

  @Nullable
  private static RuleBinding eligible(RuleBinding binding, long windowSum) {
    if (!binding.rule().eligible(windowSum)) {
      return null;
    }
    binding.recordMatch();
    return binding;
  }

  /** Immutable rule-resolution view captured once per report so reloads never tear a decision. */
  @Internal
  public static final class View {

    private final Function<String, RuleBinding> scanLoader = this::scan;
    private final @Nullable Cache<String, RuleBinding> matchCache;
    private final @Nullable Map<String, RuleBinding> exactRules;
    private final Map<String, RuleBinding> bindingsById;
    private final RuleBinding defaultBinding;
    private final RuleBinding[] scanBindings;
    private final List<RuleBinding> bindings;
    private final boolean hasShareRules;
    private final boolean hasSurgeRules;
    private final long minHotCount;
    private final long globalFloor;
    private final RuleSet ruleSet;
    private final String hash;

    private View(
      RuleSet ruleSet,
      List<RuleBinding> bindings,
      Map<String, RuleBinding> bindingsById,
      RuleBinding defaultBinding,
      @Nullable Map<String, RuleBinding> exactRules,
      RuleBinding[] scanBindings,
      @Nullable Cache<String, RuleBinding> matchCache,
      long minHotCount,
      long globalFloor,
      boolean hasShareRules,
      boolean hasSurgeRules,
      String hash
    ) {
      this.hash = hash;
      this.ruleSet = ruleSet;
      this.bindings = bindings;
      this.matchCache = matchCache;
      this.exactRules = exactRules;
      this.globalFloor = globalFloor;
      this.minHotCount = minHotCount;
      this.bindingsById = bindingsById;
      this.scanBindings = scanBindings;
      this.hasShareRules = hasShareRules;
      this.hasSurgeRules = hasSurgeRules;
      this.defaultBinding = defaultBinding;
    }

    /** @return whether any rule in this view enables {@code hotShare} */
    public boolean hasShareRules() {
      return hasShareRules;
    }

    /** @return whether any rule in this view enables {@code surgeRatio} */
    public boolean hasSurgeRules() {
      return hasSurgeRules;
    }

    /** @return smallest promotable window count across exact and non-exact rules */
    public long globalFloor() {
      return globalFloor;
    }

    /** @return whether this view indexes an effective {@code EXACT} rule for {@code key} */
    public boolean hasExactRule(String key) {
      return exactRules != null && exactRules.containsKey(key);
    }

    /** Returns the indexed effective {@code EXACT} binding for {@code key}, or {@code null} if none. */
    public @Nullable RuleBinding exactRule(String key) {
      return exactRules == null ? null : exactRules.get(key);
    }

    /** Resolves the governing binding for {@code key} via exact index, match cache, or scan. */
    public RuleBinding resolveBinding(String key) {
      if (exactRules != null) {
        RuleBinding exact = exactRules.get(key);
        if (exact != null) {
          return exact;
        }
      }
      return matchCache == null ? defaultBinding : matchCache.get(key, scanLoader);
    }

    /** Resolves the governing binding using static {@code hotCount} eligibility and counts a match. */
    @Nullable
    public RuleBinding resolveIfEligible(String key, long windowSum) {
      if (windowSum < globalFloor) {
        return null;
      }
      return resolveIfEligible(key, windowSum, exactRule(key));
    }

    /**
     * Resolves the governing binding using static {@code hotCount} eligibility with a pre-fetched
     * {@link #exactRule(String)} lookup and counts a match when eligible.
     */
    @Nullable
    public RuleBinding resolveIfEligible(String key, long windowSum, @Nullable RuleBinding exact) {
      if (exact != null) {
        return eligible(exact, windowSum);
      }
      if (windowSum < minHotCount) {
        return null;
      }
      RuleBinding binding = matchCache == null ? defaultBinding : matchCache.get(key, scanLoader);
      return eligible(binding, windowSum);
    }

    /** Read-only rule lookup without touching the match cache or match counter. */
    public HotKeyRule resolveRule(String key) {
      RuleBinding exact = exactRules == null ? null : exactRules.get(key);
      return (exact != null ? exact : scan(key)).rule();
    }

    private RuleBinding scan(String key) {
      for (RuleBinding binding : scanBindings) {
        if (binding.rule().matches(key)) {
          return binding;
        }
      }
      return defaultBinding;
    }
  }
}
