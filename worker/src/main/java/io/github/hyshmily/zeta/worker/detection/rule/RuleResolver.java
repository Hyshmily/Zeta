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
import java.util.*;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/**
 * Publishes one {@link RuleSet} at a time and caches the per-key resolution.
 *
 * <p>
 * The cache holds the resolved rule binding for the rules that need a pattern scan, default included;
 * neither effective {@code EXACT} keys nor the leading {@code NAMESPACE} segment enter it. The cache
 * is bounded because a per-key cache that grows with key cardinality would be a second
 * {@code windows} table: the tracked-key cap is the survival boundary, and a miss after eviction
 * simply re-scans.
 *
 * <p>
 * The rule set, its match cache, its exact index, its namespace table, its bindings and its
 * non-{@code EXACT} scan array are one {@link Snapshot} behind a single volatile reference. Its maps
 * and arrays are immutable, so a reader never sees a new rule set with an old cache or index.
 *
 * <p>
 * design decisions: worker detection
 */
public class RuleResolver {

  /**
   * Floor for the match cache, so a tiny HOT capacity still gets a usable cache.
   */
  private static final int MIN_CACHE_SIZE = 1_024;

  private final WorkerDetectionMetrics metrics;
  private final long cacheSize;

  /**
   * The current snapshot; replaced wholesale, and its maps and scan array are
   * immutable.
   */
  private volatile Snapshot published;

  /**
   * Creates a resolver over an initial rule set.
   *
   * @param ruleSet          the initial snapshot
   * @param maxActiveHotKeys the HOT capacity, used to size the match cache
   * @param metrics          detection meters (a meter-less instance is a no-op)
   */
  @SuppressWarnings("NullAway.Init")
  public RuleResolver(RuleSet ruleSet, int maxActiveHotKeys, WorkerDetectionMetrics metrics) {
    this.metrics = metrics;
    this.cacheSize = Math.max(MIN_CACHE_SIZE, 4L * Math.max(1, maxActiveHotKeys));
    publish(ruleSet);
  }

  /**
   * Publishes a new rule set and retires the bindings of rules it removed. A key
   * already hot under
   * a removed rule finishes its cool-down against that rule, but its late counter
   * update lands on
   * counters whose meters the publication already removed: the endpoint reports
   * the current rule
   * set, and the meters are bounded by it. Publication is serialized so the
   * snapshot, the counters
   * and the meter retirement always describe the same rule set.
   *
   * <p>
   * An identical rule set is a no-op: the published snapshot, its bindings and
   * its match cache
   * stay in place. Otherwise every rule gets a fresh binding paired with the
   * counters of its id, so
   * the binding always holds the rule instance in this snapshot; a threshold edit
   * to one rule keeps
   * the cumulative counters of every surviving id. Meters for newly added ids are
   * registered only
   * after the snapshot is fully built, so a failed publication leaves the
   * previous snapshot and its
   * meter set in place.
   *
   * @param next the new snapshot
   */
  public synchronized void publish(RuleSet next) {
    Snapshot current = published;
    if (current != null && current.hash().equals(next.hash()) && current.ruleSet().equals(next)) {
      return;
    }

    Map<String, RuleBinding> previous = current == null ? Map.of() : current.bindingsById();
    List<HotKeyRule> allRules = next.allRules();
    Map<String, RuleBinding> bindingsById = new HashMap<>(allRules.size());
    List<RuleBinding> ordered = new ArrayList<>(allRules.size());

    for (HotKeyRule rule : allRules) {
      RuleBinding old = previous.get(rule.id());
      RuleBinding binding = new RuleBinding(rule, old != null ? old.counters() : new RuleCounters());
      bindingsById.put(rule.id(), binding);
      ordered.add(binding);
    }

    // Build the whole snapshot before binding or retiring anything: a failure while
    // deriving the
    // exact index or the scan array leaves the published snapshot and its meter set
    // untouched.
    Snapshot snapshot = new Snapshot(next, ordered, bindingsById, cacheSize);

    try {
      for (RuleBinding binding : ordered) {
        // A new id is bound only now, so a snapshot that never published registers no
        // meter.
        if (!previous.containsKey(binding.rule().id())) {
          binding.counters().bind(metrics, binding.rule().id());
        }
      }
    } catch (RuntimeException | Error e) {
      // A registration failed after the snapshot was built: remove the meters this
      // publication
      // registered, so the previous snapshot's meter set stays intact.
      for (RuleBinding binding : ordered) {
        if (!previous.containsKey(binding.rule().id())) {
          binding.counters().retire(metrics);
        }
      }
      throw e;
    }
    for (Map.Entry<String, RuleBinding> entry : previous.entrySet()) {
      if (!bindingsById.containsKey(entry.getKey())) {
        entry.getValue().retire(metrics);
      }
    }
    published = snapshot;
  }

  /**
   * A consistent view of the current publication for the endpoint. One volatile
   * read backs the
   * floor, the fingerprint and every rule's counters, so a concurrent
   * {@link #publish} cannot
   * produce a mixed scrape.
   *
   * @return the snapshot
   */
  public Snapshot snapshot() {
    return published;
  }

  /**
   * Resolves the rule for one report, applying the promotion gates, the exact index and the
   * namespace table against the same published snapshot.
   *
   * <p>
   * An effective exact rule is authoritative for its key, so its own threshold
   * decides here,
   * before the match cache: a cold report for a special key must not occupy a
   * cache slot or run the
   * scan. A namespace rule is served from the snapshot's namespace table, also without the cache.
   * Every other rule is checked against its own {@code hotCount} after the
   * cache resolves it,
   * not only against the global floor, so the caller receives a binding that is
   * already eligible
   * and can hand it straight to {@code HotKeyRegistry.promote}.
   *
   * <p>
   * An eligible report advances the governing rule's match counter, whichever
   * kind of rule it
   * is. That is the single definition of {@code zeta.worker.rule.matches}: the
   * cache and the exact
   * index decide where the rule comes from, never whether the hit is counted.
   *
   * @param key       the cache key
   * @param windowSum the reported window sum
   * @return the governing binding, or {@code null} when the report is below the
   *         promotion
   *         threshold of the rule that governs it
   */
  @Nullable
  public RuleBinding resolveIfEligible(String key, long windowSum) {
    return published.resolveIfEligible(key, windowSum);
  }

  /**
   * The current binding for one rule id, for tests and diagnostics. The endpoint
   * reads the ordered
   * snapshot instead, because a per-id lookup in a loop can mix publications.
   *
   * @param ruleId the rule id
   * @return its binding, or {@code null} when the id is no longer published
   */
  @Nullable
  public RuleBinding binding(String ruleId) {
    return published.bindingsById().get(ruleId);
  }

  /**
   * One publication unit: the rule set, its match cache, its indexes and the
   * bindings, behind a
   * single volatile reference. The maps and the scan array are immutable; the
   * cache is
   * thread-safe. It is also the match cache's loader, so a resolution allocates
   * no per-call
   * function.
   *
   * <p>The match cache exists only when a rule needs a pattern scan. A default-only rule set, one
   * whose remaining rules are all {@code EXACT}, and one whose pattern rules are all
   * {@code NAMESPACE} resolve every key without a scan — the last through the namespace table — so a
   * cache would only pay a hash lookup and retain up to {@code 4 * maxActiveHotKeys} key strings to
   * answer a constant or an equality test.
   */
  public static final class Snapshot implements Function<String, RuleBinding> {

    private final Map<String, RuleBinding> bindingsById;
    private final @Nullable Cache<String, RuleBinding> matchCache;
    private final @Nullable Map<String, RuleBinding> exactRules;
    private final @Nullable NamespaceTable namespaceRules;
    private final List<RuleBinding> bindings;
    private final RuleBinding[] scanBindings;
    private final RuleBinding defaultBinding;
    private final RuleSet ruleSet;
    private final long minHotCount;
    private final long scanFloor;
    private final long nsFloor;
    private final long globalFloor;

    private Snapshot(
      RuleSet ruleSet,
      List<RuleBinding> ordered,
      Map<String, RuleBinding> bindingsById,
      long cacheSize
    ) {
      this.ruleSet = ruleSet;
      this.bindings = List.copyOf(ordered);
      this.bindingsById = Map.copyOf(bindingsById);
      this.defaultBinding = this.bindings.get(0);
      this.minHotCount = ruleSet.minHotCount();
      Map<String, RuleBinding> exact = buildExactRules(ruleSet, this.bindingsById);
      this.exactRules = exact.isEmpty() ? null : exact;

      // Split the non-EXACT rules at the first pattern rule. Everything before it is a namespace
      // pattern, and nothing after it can be answered by the namespace table: a prefix or regex rule
      // that precedes a namespace rule shadows it for some keys, so those namespaces must stay in the
      // precedence scan.
      List<RuleBinding> namespace = new ArrayList<>();
      List<RuleBinding> scan = new ArrayList<>();
      Set<String> seenNamespaces = new HashSet<>();
      boolean patternRuleSeen = false;
      for (int i = 1; i < this.bindings.size(); i++) {
        RuleBinding binding = this.bindings.get(i);
        MatchType type = binding.rule().type();
        if (type == MatchType.EXACT) {
          // An exact rule is either indexed, and consulted before this walk, or shadowed by a rule
          // that already matches its key; either way it is never the first match here.
          continue;
        }
        if (!patternRuleSeen && type == MatchType.NAMESPACE) {
          // Each key matches at most one namespace pattern, so the first rule for a pattern is the
          // only one that can win — the same rule the scan would return.
          if (seenNamespaces.add(binding.rule().pattern())) {
            namespace.add(binding);
          }
        } else {
          patternRuleSeen = true;
          scan.add(binding);
        }
      }
      this.namespaceRules = namespace.isEmpty() ? null : new NamespaceTable(namespace);
      this.scanBindings = scan.toArray(RuleBinding[]::new);

      // The three gates the resolution walks, each the minimum over the rules still reachable at that
      // point: a report below a gate cannot be eligible for any rule that gate protects.
      long floor = this.defaultBinding.rule().hotCount();
      for (RuleBinding binding : this.scanBindings) {
        floor = Math.min(floor, binding.rule().hotCount());
      }
      this.scanFloor = floor;
      for (RuleBinding binding : namespace) {
        floor = Math.min(floor, binding.rule().hotCount());
      }
      this.nsFloor = floor;
      if (this.exactRules != null) {
        for (RuleBinding binding : this.exactRules.values()) {
          floor = Math.min(floor, binding.rule().hotCount());
        }
      }
      this.globalFloor = floor;
      this.matchCache = this.scanBindings.length == 0 ? null : Caffeine.newBuilder().maximumSize(cacheSize).build();
    }

    /**
     * Indexes the {@code EXACT} rules that actually govern their key. A rule is
     * effective exactly
     * when resolving its own literal pattern returns that same rule; an earlier
     * rule that matches
     * the pattern would shadow it. The scan runs once per publication over
     * operator-authored rules,
     * against the newly published rule instances, and each binding was built for
     * that same instance.
     */
    private static Map<String, RuleBinding> buildExactRules(RuleSet ruleSet, Map<String, RuleBinding> bindingsById) {
      Map<String, RuleBinding> exact = new HashMap<>();
      for (HotKeyRule rule : ruleSet.rules()) {
        if (rule.type() == MatchType.EXACT && ruleSet.resolve(rule.pattern()) == rule) {
          exact.put(rule.pattern(), bindingsById.get(rule.id()));
        }
      }
      return Map.copyOf(exact);
    }

    /**
     * Resolves one report against this snapshot; the public
     * {@link RuleResolver#resolveIfEligible(String, long)} documents the three gates, the exact index,
     * the namespace table and the match counter.
     *
     * <p>The gates run in the order the resolution walks them, so each one protects the index or table
     * behind it. A low-threshold namespace rule raises neither {@code scanFloor} nor the match cache
     * cap: a warm key of another namespace stops at {@code windowSum < scanFloor} after an
     * allocation-free table probe instead of occupying a cache slot.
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
      }
      if (windowSum < nsFloor) {
        return null;
      }
      if (namespaceRules != null) {
        RuleBinding namespace = namespaceRules.get(key);
        if (namespace != null) {
          return eligible(namespace, windowSum);
        }
      }
      if (windowSum < scanFloor) {
        return null;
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

    /**
     * The published rule set. The fingerprint is only a cheap first filter: callers
     * that need
     * equality compare this snapshot's set, so a 64-bit collision cannot suppress a
     * real change.
     *
     * @return the published rule set
     */
    RuleSet ruleSet() {
      return ruleSet;
    }

    /** @return the rule-set fingerprint */
    public String hash() {
      return ruleSet.hash();
    }

    /** @return the default binding first, then every rule in precedence order */
    public List<RuleBinding> bindings() {
      return bindings;
    }

    /** @return every published rule id to its binding, the default included */
    Map<String, RuleBinding> bindingsById() {
      return bindingsById;
    }

    /**
     * The rule that governs one key, resolved exactly as the report path resolves
     * it: the exact
     * index, then the namespace table, then the precedence scan with the default as
     * the fallback.
     * Eligibility and the match counter are report-path concerns and stay out of
     * this read-only view.
     *
     * @param key the cache key
     * @return the governing rule; never {@code null}
     */
    public HotKeyRule resolveRule(String key) {
      RuleBinding exact = exactRules == null ? null : exactRules.get(key);
      if (exact != null) {
        return exact.rule();
      }
      RuleBinding namespace = namespaceRules == null ? null : namespaceRules.get(key);
      return (namespace != null ? namespace : apply(key)).rule();
    }

    /**
     * The match-cache loader: scans the pattern rules in precedence order and falls
     * back to the default binding. Invoked only on a cache miss, once per distinct
     * key per publication. The leading namespace segment and the exact rules are not
     * in the scan; they are resolved by the table and the index before it.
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

    /**
     * The leading {@code NAMESPACE} segment of the precedence order, compiled into one immutable
     * open-addressing table keyed by the namespace name.
     *
     * <p>A {@code NAMESPACE} pattern is a bare cache name — the rule constructor rejects one carrying
     * ':' or U+0000 — and a key matches it only when the character after the pattern is that
     * delimiter. The namespace of a key is therefore the substring before its first delimiter, and at
     * most one pattern can equal it: the patterns' key sets are disjoint, so a table hit is the rule a
     * precedence scan would return, and the segment's order cannot change the answer.
     *
     * <p>The lookup walks the key once, hashing the name with {@link String#hashCode()}'s polynomial
     * and stopping at the first delimiter. It allocates no substring, takes no lock and never touches
     * the match cache, so a low-threshold namespace rule cannot pull the keys of other namespaces into
     * a bounded per-key cache.
     */
    private static final class NamespaceTable {

      private final String[] patterns;
      private final RuleBinding[] bindings;
      private final int mask;
      private final int maxLength;

      NamespaceTable(List<RuleBinding> entries) {
        // Load factor at most one half, so the probe always meets an empty slot.
        int capacity = Math.max(2, Integer.highestOneBit(entries.size() * 2 - 1) << 1);
        this.patterns = new String[capacity];
        this.bindings = new RuleBinding[capacity];
        this.mask = capacity - 1;
        int longest = 0;
        for (RuleBinding binding : entries) {
          String pattern = binding.rule().pattern();
          longest = Math.max(longest, pattern.length());
          int slot = spread(pattern.hashCode()) & mask;
          while (patterns[slot] != null) {
            slot = (slot + 1) & mask;
          }
          patterns[slot] = pattern;
          bindings[slot] = binding;
        }
        this.maxLength = longest;
      }

      /**
       * @param key the cache key
       * @return the rule for the key's namespace, or {@code null} when no pattern names it
       */
      @Nullable
      RuleBinding get(String key) {
        // A pattern needs its delimiter inside the scan, so the longest pattern bounds the walk.
        int limit = Math.min(key.length(), maxLength + 1);
        int hash = 0;
        int separator = -1;
        for (int i = 0; i < limit; i++) {
          char c = key.charAt(i);
          if (c == ':' || c == '\u0000') {
            separator = i;
            break;
          }
          hash = 31 * hash + c;
        }
        if (separator <= 0) {
          // No delimiter, or an empty namespace: no pattern can be a strict prefix of the key.
          return null;
        }
        for (int slot = spread(hash) & mask; ; slot = (slot + 1) & mask) {
          String pattern = patterns[slot];
          if (pattern == null) {
            return null;
          }
          if (pattern.length() == separator && key.regionMatches(0, pattern, 0, separator)) {
            return bindings[slot];
          }
        }
      }

      /** The same fold the registry applies to a key hash, so both indexes spread alike. */
      private static int spread(int hash) {
        return hash ^ (hash >>> 16);
      }
    }
  }
}
