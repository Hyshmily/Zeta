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
 * Resolves the rule for a report against one immutable {@link RuleSet} and caches per-key pattern
 * resolutions.
 *
 * <p>The cache holds the resolved rule binding for rules that need a pattern scan, default
 * included; effective {@code EXACT} keys do not enter it. The cache is bounded because a per-key
 * cache that grows with key cardinality would be a second {@code windows} table: a miss after
 * eviction simply re-scans. When no rule needs a pattern scan (default-only or {@code EXACT}-only),
 * no cache is allocated.
 *
 * <p>design decisions: worker detection
 */
public class RuleResolver {

  /** Floor for the match cache, so a tiny HOT capacity still gets a usable cache. */
  private static final int MIN_CACHE_SIZE = 1_024;

  private final @Nullable Cache<String, RuleBinding> matchCache;
  private final @Nullable Map<String, RuleBinding> exactRules;
  private final Function<String, RuleBinding> scanLoader = this::scan;
  private final Map<String, RuleBinding> bindingsById;
  private final RuleBinding defaultBinding;
  private final RuleBinding[] scanBindings;
  private final List<RuleBinding> bindings;
  private final long minHotCount;
  private final long globalFloor;
  private final String hash;

  /**
   * Builds the immutable indexes over the configured rule set and registers its per-rule meters.
   *
   * <p>Indexes and bindings are constructed before any meter is registered, so a failed
   * registration fails startup instead of leaving partially wired counters.
   *
   * @param ruleSet          the configured rule set
   * @param maxActiveHotKeys the HOT capacity, for sizing the match cache
   * @param metrics          detection meters (a meter-less instance is a no-op)
   */
  public RuleResolver(RuleSet ruleSet, int maxActiveHotKeys, WorkerDetectionMetrics metrics) {
    List<HotKeyRule> allRules = ruleSet.allRules();
    Map<String, RuleBinding> byId = new HashMap<>(allRules.size());
    List<RuleBinding> ordered = new ArrayList<>(allRules.size());
    for (HotKeyRule rule : allRules) {
      RuleBinding binding = new RuleBinding(rule);
      byId.put(rule.id(), binding);
      ordered.add(binding);
    }

    this.hash = ruleSet.hash();
    this.bindings = List.copyOf(ordered);
    this.bindingsById = Map.copyOf(byId);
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
    long cacheSize = Math.max(MIN_CACHE_SIZE, 4L * maxActiveHotKeys);
    this.matchCache = this.scanBindings.length == 0 ? null : Caffeine.newBuilder().maximumSize(cacheSize).build();

    for (RuleBinding binding : this.bindings) {
      binding.bind(metrics);
    }
  }

  /**
   * Resolves the rule for one report, applying the promotion gates and the exact index.
   *
   * <p>An effective exact rule is authoritative for its key, so its own threshold decides here,
   * before the match cache: a cold report for a special key must not occupy a cache slot or run the
   * scan. Every other rule is checked against its own {@code hotCount} after resolution, so the
   * caller receives a binding that is already eligible and can hand it straight to
   * {@code HotKeyRegistry.promote}.
   *
   * <p>An eligible report advances the governing rule's match counter, whichever kind of rule it
   * is. That is the single definition of {@code zeta.worker.rule.matches}.
   *
   * @param key       the cache key
   * @param windowSum the reported window sum
   * @return the governing binding, or {@code null} when the report is below the promotion threshold
   *         of the rule that governs it
   */
  @Nullable
  public RuleBinding resolveIfEligible(String key, long windowSum) {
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
    RuleBinding binding = matchCache == null ? defaultBinding : matchCache.get(key, scanLoader);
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
    return (exact != null ? exact : scan(key)).rule();
  }

  /** @return the promotion floor */
  public long minHotCount() {
    return minHotCount;
  }

  /** @return the rule-set fingerprint */
  public String hash() {
    return hash;
  }

  /** @return the default binding first, then every rule in precedence order */
  public List<RuleBinding> bindings() {
    return bindings;
  }

  /**
   * The binding for one rule id, for tests and diagnostics.
   *
   * @param ruleId the rule id
   * @return its binding, or {@code null} when no rule carries that id
   */
  @Nullable
  public RuleBinding binding(String ruleId) {
    return bindingsById.get(ruleId);
  }

  /**
   * The match-cache loader: scans the pattern rules in precedence order and falls back to the
   * default binding. Exact rules are not in the scan; the index resolves them before it.
   *
   * <p><b>Longest prefix wins for free.</b> {@link HotKeyRule#compareTo} orders by priority
   * descending, specificity, then pattern length descending, so the first {@code startsWith} hit is
   * the most specific one.
   *
   * @param key the cache key
   * @return the governing binding; never {@code null}
   */
  private RuleBinding scan(String key) {
    for (RuleBinding binding : scanBindings) {
      if (binding.rule().matches(key)) {
        return binding;
      }
    }
    return defaultBinding;
  }
}
