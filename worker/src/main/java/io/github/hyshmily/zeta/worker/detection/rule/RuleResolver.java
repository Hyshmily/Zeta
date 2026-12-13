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
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/**
 * Resolves the rule for a report against one {@link RuleSet} and caches the per-key resolution.
 *
 * <p>
 * The cache holds the resolved rule binding for the rules that need a pattern scan, default
 * included; effective {@code EXACT} keys do not enter it. The cache is bounded because a per-key
 * cache that grows with key cardinality would be a second {@code windows} table: the tracked-key
 * cap is the survival boundary, and a miss after eviction simply re-scans.
 *
 * <p>
 * The rule set, its match cache, its exact index, its bindings and its non-{@code EXACT} scan array
 * are one immutable {@link Snapshot} built once at construction. The Worker's rules come from its
 * startup configuration, so there is no second publication to swap in.
 *
 * <p>
 * design decisions: worker detection
 */
public class RuleResolver {

  /**
   * Floor for the match cache, so a tiny HOT capacity still gets a usable cache.
   */
  private static final int MIN_CACHE_SIZE = 1_024;

  /** The one publication, built by the constructor. */
  private final Snapshot published;

  /**
   * Builds the snapshot over the configured rule set and registers its per-rule meters.
   *
   * <p>The snapshot is built before any meter is registered, so a failed registration fails startup
   * instead of publishing a rule set whose counters are partially wired.
   *
   * @param ruleSet          the configured snapshot
   * @param maxActiveHotKeys the HOT capacity, for sizing the match cache
   * @param metrics          detection meters (a meter-less instance is a no-op)
   */
  public RuleResolver(RuleSet ruleSet, int maxActiveHotKeys, WorkerDetectionMetrics metrics) {
    long cacheSize = Math.max(MIN_CACHE_SIZE, 4L * maxActiveHotKeys);
    List<HotKeyRule> allRules = ruleSet.allRules();
    Map<String, RuleBinding> bindingsById = new HashMap<>(allRules.size());
    List<RuleBinding> ordered = new ArrayList<>(allRules.size());
    for (HotKeyRule rule : allRules) {
      RuleBinding binding = new RuleBinding(rule);
      bindingsById.put(rule.id(), binding);
      ordered.add(binding);
    }

    Snapshot snapshot = new Snapshot(cacheSize, ruleSet, ordered, bindingsById);
    for (RuleBinding binding : ordered) {
      binding.bind(metrics);
    }
    this.published = snapshot;
  }

  /**
   * The published rule set and its counters, for the endpoint.
   *
   * @return the snapshot
   */
  public Snapshot snapshot() {
    return published;
  }

  /**
   * Resolves the rule for one report, applying the promotion gates and the exact index against the
   * same published snapshot.
   *
   * <p>
   * An effective exact rule is authoritative for its key, so its own threshold decides here, before
   * the match cache: a cold report for a special key must not occupy a cache slot or run the scan.
   * Every other rule is checked against its own {@code hotCount} after the cache resolves it, not
   * only against the global floor, so the caller receives a binding that is already eligible and can
   * hand it straight to {@code HotKeyRegistry.promote}.
   *
   * <p>
   * An eligible report advances the governing rule's match counter, whichever kind of rule it is.
   * That is the single definition of {@code zeta.worker.rule.matches}: the cache and the exact index
   * decide where the rule comes from, never whether the hit is counted.
   *
   * @param key       the cache key
   * @param windowSum the reported window sum
   * @return the governing binding, or {@code null} when the report is below the promotion threshold
   *         of the rule that governs it
   */
  @Nullable
  public RuleBinding resolveIfEligible(String key, long windowSum) {
    return published.resolveIfEligible(key, windowSum);
  }

  /**
   * The binding for one rule id, for tests and diagnostics. The endpoint reads the ordered
   * snapshot's binding list instead of looking up ids individually.
   *
   * @param ruleId the rule id
   * @return its binding, or {@code null} when no rule carries that id
   */
  @Nullable
  public RuleBinding binding(String ruleId) {
    return published.bindingsById.get(ruleId);
  }

  /**
   * One immutable publication unit: the rule set, its match cache, its indexes and the bindings,
   * built once at construction. The maps and the scan array are immutable; the cache is thread-safe.
   * It is also the match cache's loader, so a resolution allocates no per-call function.
   *
   * <p>The match cache exists only when a rule needs a pattern scan. A default-only rule set and one
   * whose remaining rules are all {@code EXACT} resolve every key by an equality test, so a cache
   * would only pay a hash lookup and retain up to {@code 4 * maxActiveHotKeys} key strings to answer
   * a constant.
   */
  public static final class Snapshot implements Function<String, RuleBinding> {

    private final @Nullable Cache<String, RuleBinding> matchCache;
    private final @Nullable Map<String, RuleBinding> exactRules;
    private final Map<String, RuleBinding> bindingsById;
    private final RuleBinding defaultBinding;
    private final RuleBinding[] scanBindings;
    private final List<RuleBinding> bindings;
    private final long minHotCount;
    private final long globalFloor;
    private final RuleSet ruleSet;

    private Snapshot(
      long cacheSize,
      RuleSet ruleSet,
      List<RuleBinding> ordered,
      Map<String, RuleBinding> bindingsById
    ) {
      this.ruleSet = ruleSet;
      this.bindings = List.copyOf(ordered);
      this.bindingsById = Map.copyOf(bindingsById);
      this.defaultBinding = this.bindings.get(0);
      this.minHotCount = ruleSet.minHotCount();

      // Index effective EXACT rules (those not shadowed by an earlier rule), collect remaining
      // rules for the precedence scan (HotKeyRule.ORDER already sorts prefixes longest-first within
      // a priority), and fold exact thresholds into globalFloor in a single pass.
      long floor = this.minHotCount;
      Map<String, RuleBinding> exact = null;
      List<RuleBinding> scan = new ArrayList<>();
      for (int i = 1; i < this.bindings.size(); i++) {
        RuleBinding binding = this.bindings.get(i);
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
      this.exactRules = exact == null ? null : Map.copyOf(exact);
      this.scanBindings = scan.toArray(RuleBinding[]::new);
      this.globalFloor = floor;
      this.matchCache = this.scanBindings.length == 0 ? null : Caffeine.newBuilder().maximumSize(cacheSize).build();
    }

    /**
     * Resolves one report against this snapshot; the public
     * {@link RuleResolver#resolveIfEligible(String, long)} documents the gates, the exact index and
     * the match counter.
     *
     * <p>The gates run in the order the resolution walks them, so each one protects the index or the
     * cache behind it. An exact rule lifts its own key over {@code minHotCount} through the index,
     * which is why the first gate has to be {@code globalFloor}; when no exact rules exist,
     * {@code globalFloor == minHotCount} and the second comparison is skipped.
     *
     * @param key       the cache key
     * @param windowSum the reported window sum
     * @return the governing binding, or {@code null} when the report is below its threshold
     */
    @Nullable
    private RuleBinding resolveIfEligible(String key, long windowSum) {
      if (windowSum < globalFloor) {
        return null;
      }
      if (exactRules != null) {
        RuleBinding exact = exactRules.get(key);
        if (exact != null) {
          return eligible(exact, windowSum);
        }
        if (windowSum < minHotCount) {
          return null;
        }
      }
      RuleBinding binding = matchCache == null ? defaultBinding : matchCache.get(key, this);
      return eligible(binding, windowSum);
    }

    @Nullable
    private static RuleBinding eligible(RuleBinding binding, long windowSum) {
      if (!binding.rule().eligible(windowSum)) {
        return null;
      }

      binding.recordMatch();
      return binding;
    }

    /** @return the promotion floor */
    public long minHotCount() {
      return minHotCount;
    }

    /** @return the rule-set fingerprint */
    public String hash() {
      return ruleSet.hash();
    }

    /** @return the default binding first, then every rule in precedence order */
    public List<RuleBinding> bindings() {
      return bindings;
    }

    /**
     * The rule that governs one key, resolved exactly as the report path resolves it: the exact
     * index, then the precedence scan with the default as the fallback. Eligibility and the match
     * counter are report-path concerns and stay out of this read-only view.
     *
     * @param key the cache key
     * @return the governing rule; never {@code null}
     */
    public HotKeyRule resolveRule(String key) {
      RuleBinding exact = exactRules == null ? null : exactRules.get(key);
      return (exact != null ? exact : apply(key)).rule();
    }

    /**
     * The match-cache loader: scans the pattern rules in precedence order and falls back to the
     * default binding. Invoked only on a cache miss, once per distinct key per publication. The exact
     * rules are not in the scan; the index resolves them before it.
     *
     * <p><b>Longest prefix wins for free.</b> {@link HotKeyRule#compareTo} is ordered by priority
     * descending, then specificity, then pattern length descending. Prefix rules therefore arrive in
     * this array longest-first within one priority, so the first {@code startsWith} hit is the most
     * specific one and longest-prefix resolution needs neither a trie nor a second table.
     *
     * @param key the cache key
     * @return the governing binding; never {@code null}
     */
    @Override
    public RuleBinding apply(String key) {
      for (RuleBinding binding : scanBindings) {
        if (binding.rule().matches(key)) {
          return binding;
        }
      }
      return defaultBinding;
    }
  }
}
