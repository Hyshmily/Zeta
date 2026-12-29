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

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

/**
 * An immutable, totally ordered rule snapshot plus its derived promotion floor
 * and fingerprint.
 *
 * <p>
 * The snapshot is built once from the Worker's startup configuration, so every derived fact —
 * precedence order, floor and fingerprint — is computed in the constructor and cannot disagree with
 * the rules.
 *
 * <p>
 * {@link #hash()} is a fingerprint of the effective rule text, computed once
 * per rule set and
 * exposed by the Worker's detection endpoint: every Worker loading the same
 * YAML computes the same
 * value, so comparing two Workers' endpoints is the observable signal that they
 * judge traffic
 * differently.
 */
public final class RuleSet {

  private final List<String> unreachableShadowRuleIds;
  private final List<HotKeyRule> candidateRules;
  private final List<HotKeyRule> activeRules;
  private final List<HotKeyRule> shadowRules;
  private final List<HotKeyRule> allRules;
  private final HotKeyRule defaultRule;
  private final List<HotKeyRule> rules;
  private final long admitMinHotCount;
  private final long minHotCount;
  private final String hash;

  /**
   * Derives every fact the snapshot exposes from the already-sorted rules. The constructor is
   * private so the plane split, candidate precedence, floors, and fingerprint can only be produced
   * together; {@link #of} is the single entry point.
   *
   * @param ordered     all configured rules in precedence order, excluding the default
   * @param defaultRule the active rule unmatched keys resolve to
   */
  private RuleSet(List<HotKeyRule> ordered, HotKeyRule defaultRule) {
    this.rules = List.copyOf(ordered);
    this.defaultRule = defaultRule;
    this.allRules = allOf(this.rules, defaultRule);

    List<HotKeyRule> active = new ArrayList<>(ordered.size());
    List<HotKeyRule> shadow = new ArrayList<>();
    long activeFloor = defaultRule.hotCount();
    long shadowFloor = activeFloor;
    for (HotKeyRule rule : this.rules) {
      if (rule.isShadow()) {
        shadow.add(rule);
        if (rule.type() != MatchType.EXACT) {
          shadowFloor = Math.min(shadowFloor, rule.hotCount());
        }
      } else {
        active.add(rule);
        if (rule.type() != MatchType.EXACT) {
          activeFloor = Math.min(activeFloor, rule.hotCount());
        }
      }
    }
    this.activeRules = List.copyOf(active);
    this.shadowRules = List.copyOf(shadow);
    this.candidateRules = this.shadowRules.isEmpty() ? this.activeRules : buildCandidateOrder(this.rules);
    this.unreachableShadowRuleIds = this.shadowRules.isEmpty() ? List.of() : findUnreachableShadows(this.shadowRules);
    this.minHotCount = activeFloor;
    this.admitMinHotCount = Math.min(activeFloor, shadowFloor);
    this.hash = fingerprint(canonical(this.allRules));
  }

  /**
   * Builds a snapshot from an unordered rule list: sorts the rules into precedence order, separates
   * active and shadow planes, derives candidate precedence and promotion floors, and fingerprints
   * the canonical text once.
   *
   * <p>Rule ids must be unique across both modes and the default rule so Micrometer tags and admin
   * mutations identify exactly one rule. The default rule must be {@link RuleMode#ACTIVE}.
   *
   * @param rules       the configured rules, in any order
   * @param defaultRule the active rule unmatched keys resolve to; never {@code null}
   * @return the immutable snapshot
   * @throws IllegalArgumentException when the default rule is shadow or two rules share an id
   */
  public static RuleSet of(List<HotKeyRule> rules, HotKeyRule defaultRule) {
    if (defaultRule.isShadow()) {
      throw new IllegalArgumentException("default rule '" + defaultRule.id() + "' must be ACTIVE");
    }
    List<HotKeyRule> ordered = new ArrayList<>(rules);
    ordered.sort(null);
    Set<String> ids = new HashSet<>(ordered.size() + 1);
    ids.add(defaultRule.id());
    for (HotKeyRule rule : ordered) {
      if (!ids.add(rule.id())) {
        throw new IllegalArgumentException("duplicate rule id: " + rule.id());
      }
    }
    return new RuleSet(ordered, defaultRule);
  }

  /** @return all configured rules (active and shadow) in precedence order, excluding the default */
  public List<HotKeyRule> rules() {
    return rules;
  }

  /** @return active configured rules in precedence order, excluding the default */
  public List<HotKeyRule> activeRules() {
    return activeRules;
  }

  /** @return shadow configured rules in precedence order */
  public List<HotKeyRule> shadowRules() {
    return shadowRules;
  }

  /** @return {@code true} when at least one {@link RuleMode#SHADOW} rule is configured */
  public boolean hasShadowRules() {
    return !shadowRules.isEmpty();
  }

  /**
   * Candidate ordering across both planes: preserves {@link HotKeyRule} precedence while ranking
   * {@link RuleMode#SHADOW} ahead of {@link RuleMode#ACTIVE} rules sharing identical
   * {@code (priority, type, pattern)}.
   */
  public List<HotKeyRule> candidateRules() {
    return candidateRules;
  }

  /** @return ids of duplicate shadow rules shadowed by an earlier shadow rule with identical {@code (priority, type, pattern)} */
  public List<String> unreachableShadowRuleIds() {
    return unreachableShadowRuleIds;
  }

  /** @return the rule unmatched keys resolve to */
  public HotKeyRule defaultRule() {
    return defaultRule;
  }

  /**
   * The lowest {@code hotCount} among active rules the floor can gate (the default and non-{@code
   * EXACT} active rules); shadow rules never lower this floor.
   *
   * @return the active promotion floor
   */
  public long minHotCount() {
    return minHotCount;
  }

  /**
   * The lowest {@code hotCount} across the default and all non-{@code EXACT} rules in both active
   * and shadow planes, used solely to calibrate the detector's admission gate.
   *
   * @return the admission-gate calibration floor
   */
  public long admitMinHotCount() {
    return admitMinHotCount;
  }

  /**
   * @return the first 16 hex characters of the SHA-256 of the canonical rule text
   */
  public String hash() {
    return hash;
  }

  /**
   * Every rule the snapshot exposes, the default first: the rule unmatched keys resolve to, then
   * the precedence-ordered rules. The endpoint, the resolver's binding map and the fingerprint all
   * read this one view instead of each rebuilding "default plus rules".
   *
   * @return an immutable list; the default rule is element {@code 0}
   */
  public List<HotKeyRule> allRules() {
    return allRules;
  }

  /**
   * Resolves the active rule that governs {@code key}; shadow rules are never returned.
   *
   * @param key the cache key
   * @return the first matching active rule, or {@link #defaultRule()} when none matches
   */
  public HotKeyRule resolve(String key) {
    return resolveActive(key);
  }

  /**
   * Resolves the active rule that governs {@code key}; shadow rules are never returned.
   *
   * @param key the cache key
   * @return the first matching active rule, or {@link #defaultRule()} when none matches
   */
  public HotKeyRule resolveActive(String key) {
    for (HotKeyRule rule : activeRules) {
      if (rule.matches(key)) {
        return rule;
      }
    }
    return defaultRule;
  }

  /**
   * Resolves the winning rule across both planes under candidate precedence (where a shadow rule
   * ranks ahead of an active rule sharing identical {@code (priority, type, pattern)}).
   *
   * @param key the cache key
   * @return the winning active or shadow rule, or {@link #defaultRule()} when none matches
   */
  public HotKeyRule resolveCandidate(String key) {
    for (HotKeyRule rule : candidateRules) {
      if (rule.matches(key)) {
        return rule;
      }
    }
    return defaultRule;
  }

  private static List<HotKeyRule> buildCandidateOrder(List<HotKeyRule> ordered) {
    List<HotKeyRule> candidates = new ArrayList<>(ordered);
    for (int i = 0; i < candidates.size(); i++) {
      HotKeyRule current = candidates.get(i);
      if (current.isShadow()) {
        continue;
      }
      int promoted = -1;
      for (int j = i + 1; j < candidates.size(); j++) {
        HotKeyRule later = candidates.get(j);
        if (later.isShadow() && sameSlot(current, later)) {
          promoted = j;
          break;
        }
      }
      if (promoted > i) {
        HotKeyRule shadow = candidates.remove(promoted);
        candidates.add(i, shadow);
      }
    }
    return List.copyOf(candidates);
  }

  private static List<String> findUnreachableShadows(List<HotKeyRule> shadowRules) {
    Set<MatchSlot> seen = new HashSet<>(shadowRules.size());
    List<String> unreachable = new ArrayList<>();
    for (HotKeyRule rule : shadowRules) {
      if (!seen.add(new MatchSlot(rule.priority(), rule.type(), rule.pattern()))) {
        unreachable.add(rule.id());
      }
    }
    return unreachable.isEmpty() ? List.of() : List.copyOf(unreachable);
  }

  private static boolean sameSlot(HotKeyRule first, HotKeyRule second) {
    return (
      first.priority() == second.priority() && first.type() == second.type() && first.pattern().equals(second.pattern())
    );
  }

  private record MatchSlot(int priority, MatchType type, String pattern) {}

  /**
   * Builds the canonical text the fingerprint is taken over.
   *
   * @return a stable, order-sensitive representation of every rule's effective
   *         parameters
   */
  public String canonical() {
    return canonical(allRules);
  }

  /**
   * Computes the fingerprint of a canonical rule text.
   *
   * @param canonical the text produced by {@link #canonical()}
   * @return 16 lowercase hex characters
   */
  public static String fingerprint(String canonical) {
    try {
      byte[] digest = MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(digest, 0, 8);
    } catch (NoSuchAlgorithmException e) {
      // SHA-256 is mandatory on every Java platform.
      throw new IllegalStateException("SHA-256 unavailable", e);
    }
  }

  private static List<HotKeyRule> allOf(List<HotKeyRule> rules, HotKeyRule defaultRule) {
    List<HotKeyRule> all = new ArrayList<>(rules.size() + 1);
    all.add(defaultRule);
    all.addAll(rules);
    return List.copyOf(all);
  }

  private static String canonical(List<HotKeyRule> rules) {
    StringBuilder sb = new StringBuilder(256);
    for (HotKeyRule rule : rules) {
      sb.append(rule.definition()).append('\n');
    }
    return sb.toString();
  }

  @Override
  public String toString() {
    return "RuleSet[hash=" + hash + ", rules=" + rules.size() + "]";
  }
}
