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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Every rule type counts the same quantity: one match per report that clears its threshold. */
class RuleResolverTest {

  private SimpleMeterRegistry registry;
  private WorkerDetectionMetrics metrics;
  private RuleResolver resolver;
  private HotKeyRule rule;
  private HotKeyRule defaults;

  @BeforeEach
  void setUp() {
    registry = new SimpleMeterRegistry();
    metrics = new WorkerDetectionMetrics(registry);
    rule = new HotKeyRule("r", MatchType.PREFIX, "k", 0, 0, 5, 0L, 0L, 60_000L, null);
    defaults = new HotKeyRule("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 100, 0L, 0L, 60_000L, null);
    resolver = new RuleResolver(RuleSet.of(List.of(rule), defaults), 4, metrics);
  }

  @AfterEach
  void tearDown() {
    registry.close();
  }

  @Test
  void everyEligibleReportCountsOneMatch() {
    assertThat(resolver.resolveIfEligible("k1", 5)).isSameAs(resolver.binding("r"));
    assertThat(resolver.resolveIfEligible("k1", 5)).isSameAs(resolver.binding("r"));

    assertThat(resolver.binding("r").matches()).isEqualTo(2);
    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_RULE_MATCHES).tag("rule", "r").functionCounter().count()
    ).isEqualTo(2.0d);
  }

  @Test
  void theDefaultRuleCountsEveryEligibleReport() {
    assertThat(resolver.resolveIfEligible("other", 100).rule().id()).isEqualTo("defaults");
    assertThat(resolver.resolveIfEligible("other", 100).rule().id()).isEqualTo("defaults");

    assertThat(resolver.binding("defaults").matches()).isEqualTo(2);
    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_RULE_MATCHES).tag("rule", "defaults").functionCounter().count()
    ).isEqualTo(2.0d);
  }

  @Test
  void indexesEffectiveExactRulesAndOmitsShadowedOnes() {
    HotKeyRule shadowingPrefix = new HotKeyRule(
      "user-prefix",
      MatchType.PREFIX,
      "user:",
      1,
      0,
      50,
      0L,
      0L,
      60_000L,
      null
    );
    HotKeyRule shadowedExact = new HotKeyRule("shadowed", MatchType.EXACT, "user:42", 0, 1, 5, 0L, 0L, 60_000L, null);
    HotKeyRule effectiveExact = new HotKeyRule("solo", MatchType.EXACT, "solo", 0, 2, 5, 0L, 0L, 60_000L, null);
    defaults = new HotKeyRule("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 100, 0L, 0L, 60_000L, null);
    RuleSet set = RuleSet.of(List.of(shadowingPrefix, shadowedExact, effectiveExact), defaults);
    RuleResolver exactAware = new RuleResolver(set, 4, metrics);

    assertThat(exactAware.resolveIfEligible("solo", 5).rule())
      .as("the indexed exact rule bypasses the floor and meets its own threshold")
      .isSameAs(effectiveExact);
    assertThat(exactAware.resolveIfEligible("user:42", 0))
      .as("the shadowed exact rule does not lift its key over the floor")
      .isNull();
    assertThat(exactAware.resolveIfEligible("user:42", 50).rule()).isSameAs(shadowingPrefix);
  }

  /**
   * A cold report for an effective exact key must be rejected before the match cache: the rule's
   * own threshold, not the global floor, is the authority, and a below-threshold report must not
   * occupy a cache slot or advance the match counter.
   */
  @Test
  void anExactRuleBelowItsOwnThresholdIsNotCachedOrCounted() {
    HotKeyRule exact = new HotKeyRule("solo", MatchType.EXACT, "solo", 0, 0, 5, 0L, 0L, 60_000L, null);
    defaults = new HotKeyRule("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 100, 0L, 0L, 60_000L, null);
    RuleResolver exactAware = new RuleResolver(RuleSet.of(List.of(exact), defaults), 4, metrics);

    assertThat(exactAware.resolveIfEligible("solo", 4)).isNull();
    assertThat(exactAware.binding("solo").matches()).as("no scan, no match counter").isZero();

    assertThat(exactAware.resolveIfEligible("solo", 5).rule()).isSameAs(exact);
    assertThat(exactAware.binding("solo").matches()).isEqualTo(1);
  }

  /**
   * An eligible exact key is served from the index, not the bounded match cache, and every
   * eligible report counts — the counter is a match count, not a once-per-publication flag.
   */
  @Test
  void everyEligibleExactReportCountsOneMatch() {
    HotKeyRule exact = new HotKeyRule("solo", MatchType.EXACT, "solo", 0, 0, 5, 0L, 0L, 60_000L, null);
    defaults = new HotKeyRule("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 100, 0L, 0L, 60_000L, null);
    RuleResolver exactAware = new RuleResolver(RuleSet.of(List.of(exact), defaults), 4, metrics);

    assertThat(exactAware.resolveIfEligible("solo", 5).rule()).isSameAs(exact);
    assertThat(exactAware.resolveIfEligible("solo", 6).rule()).isSameAs(exact);
    assertThat(exactAware.binding("solo").matches()).isEqualTo(2);
  }

  /**
   * A resolved non-exact rule is gated by its own {@code hotCount}, not only by the global floor:
   * a report that clears the floor but not the rule's threshold must not reach {@code promote}.
   */
  @Test
  void aResolvedRuleBelowItsOwnThresholdIsNotEligible() {
    HotKeyRule prefix = new HotKeyRule("k", MatchType.PREFIX, "k", 0, 0, 100, 0L, 0L, 60_000L, null);
    defaults = new HotKeyRule("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 5, 0L, 0L, 60_000L, null);
    RuleResolver gate = new RuleResolver(RuleSet.of(List.of(prefix), defaults), 4, metrics);

    assertThat(gate.resolveIfEligible("k1", 99)).isNull();
    assertThat(gate.binding("k").matches()).as("a below-threshold report is not a match").isZero();
    assertThat(gate.resolveIfEligible("k1", 100).rule()).isSameAs(prefix);
    assertThat(gate.binding("k").matches()).isEqualTo(1);
  }

  /**
   * The global floor can never gate an effective exact rule: an exact rule below
   * {@code minHotCount} still promotes its own key at its own threshold, while every other key keeps
   * the floor.
   */
  @Test
  void anExactRuleBelowTheGlobalFloorStillPromotesAtItsOwnThreshold() {
    HotKeyRule exact = new HotKeyRule("vip", MatchType.EXACT, "vip:1", 0, 0, 3, 0L, 0L, 60_000L, null);
    defaults = new HotKeyRule("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 100, 0L, 0L, 60_000L, null);
    RuleSet exactAwareRules = RuleSet.of(List.of(exact), defaults);
    RuleResolver exactAware = new RuleResolver(exactAwareRules, 4, metrics);

    assertThat(exactAware.snapshot().minHotCount())
      .as("the floor only covers the rules the scan resolves")
      .isEqualTo(100L);
    assertThat(exactAwareRules.minPromotableCount())
      .as("a gate for single hits must be calibrated on the exact rule's own threshold")
      .isEqualTo(3L);

    assertThat(exactAware.resolveIfEligible("vip:1", 2)).as("below even the exact threshold").isNull();
    assertThat(exactAware.resolveIfEligible("vip:1", 3).rule()).isSameAs(exact);
    assertThat(exactAware.resolveIfEligible("other", 99)).as("the floor still gates every other key").isNull();
  }

  /**
   * Within one priority the rules are ordered by type, then by pattern length descending, so the
   * prefix scan needs no trie: the first {@code startsWith} hit is the longest prefix for the key.
   */
  @Test
  void theLongestPrefixWinsAtEqualPriority() {
    HotKeyRule users = new HotKeyRule("users", MatchType.PREFIX, "users:", 0, 0, 5, 0L, 0L, 60_000L, null);
    HotKeyRule vip = new HotKeyRule("vip", MatchType.PREFIX, "users:vip:", 0, 1, 5, 0L, 0L, 60_000L, null);
    defaults = new HotKeyRule("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 100, 0L, 0L, 60_000L, null);
    RuleResolver resolver = new RuleResolver(RuleSet.of(List.of(users, vip), defaults), 4, metrics);

    assertThat(resolver.resolveIfEligible("users:vip:1", 5).rule())
      .as("both prefixes match, the longer one governs")
      .isSameAs(vip);
    assertThat(resolver.resolveIfEligible("users:basic:1", 5).rule()).isSameAs(users);
    assertThat(resolver.snapshot().resolveRule("users:vip:1")).isSameAs(vip);
    assertThat(resolver.snapshot().resolveRule("users:basic:1")).isSameAs(users);
  }

  @Test
  void exactAndPrefixStillSelectTheirOwnKeys() {
    HotKeyRule exact = new HotKeyRule("exact", MatchType.EXACT, "users:42", 0, 0, 5, 0L, 0L, 60_000L, null);
    HotKeyRule prefix = new HotKeyRule("prefix", MatchType.PREFIX, "users:", 0, 1, 5, 0L, 0L, 60_000L, null);

    assertThat(exact.matches("users:42")).isTrue();
    assertThat(exact.matches("users:420")).isFalse();
    assertThat(prefix.matches("users:42")).isTrue();
    assertThat(prefix.matches("users:420")).isTrue();
    assertThat(prefix.matches("users2:42")).as("a raw prefix spans whatever starts with it").isFalse();
  }

  /** Only {@code REGEX} may carry a compiled pattern; the other matchers compare the text itself. */
  @Test
  void aNonRegexRuleRejectsACompiledRegex() {
    assertThatThrownBy(() ->
      new HotKeyRule("prefix", MatchType.PREFIX, "users:", 0, 0, 5, 0L, 0L, 60_000L, Pattern.compile("users:"))
    )
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("non-regex");
  }

  /**
   * Priority, not pattern length, is the primary key: a shorter prefix that outranks a longer one
   * still governs the keys it matches.
   */
  @Test
  void aHigherPriorityPrefixOutranksALongerOne() {
    HotKeyRule prefix = new HotKeyRule("prefix", MatchType.PREFIX, "users:v", 1, 0, 5, 0L, 0L, 60_000L, null);
    HotKeyRule longer = new HotKeyRule("longer", MatchType.PREFIX, "users:vip:", 0, 1, 5, 0L, 0L, 60_000L, null);
    defaults = new HotKeyRule("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 100, 0L, 0L, 60_000L, null);
    RuleResolver resolver = new RuleResolver(RuleSet.of(List.of(prefix, longer), defaults), 4, metrics);

    assertThat(resolver.resolveIfEligible("users:vip:1", 5).rule()).isSameAs(prefix);
    assertThat(resolver.snapshot().resolveRule("users:vip:1")).isSameAs(prefix);
  }

  /** Two prefixes that share a head stay disjoint: a prefix is text, so it ends where its separator ends. */
  @Test
  void prefixesThatShareAHeadStayDisjoint() {
    HotKeyRule user = new HotKeyRule("user", MatchType.PREFIX, "user:", 0, 0, 5, 0L, 0L, 60_000L, null);
    HotKeyRule users = new HotKeyRule("users", MatchType.PREFIX, "users:", 0, 1, 5, 0L, 0L, 60_000L, null);
    defaults = new HotKeyRule("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 100, 0L, 0L, 60_000L, null);
    RuleResolver resolver = new RuleResolver(RuleSet.of(List.of(user, users), defaults), 4, metrics);

    assertThat(resolver.resolveIfEligible("user:1", 5).rule()).isSameAs(user);
    assertThat(resolver.resolveIfEligible("users:1", 5).rule()).isSameAs(users);
    assertThat(resolver.resolveIfEligible("user_name:1", 5)).as("the sibling prefix is in neither").isNull();
    assertThat(resolver.resolveIfEligible("user_name:1", 100).rule().id()).isEqualTo("defaults");
  }
}
