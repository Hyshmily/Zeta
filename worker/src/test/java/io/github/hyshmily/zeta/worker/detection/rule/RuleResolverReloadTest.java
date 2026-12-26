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

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Atomic reload contracts for {@link RuleResolver}: hash skip, counters, meters, and share windows. */
@ZetaUnitTest
class RuleResolverReloadTest {

  private static final WindowGeometry WINDOW = WindowGeometry.of(1_024L, 16);

  private SimpleMeterRegistry registry;
  private WorkerDetectionMetrics metrics;
  private List<RuleSet> reloadedSets;

  @BeforeEach
  void setUp() {
    registry = new SimpleMeterRegistry();
    metrics = new WorkerDetectionMetrics(registry);
    reloadedSets = new ArrayList<>();
  }

  @AfterEach
  void tearDown() {
    registry.close();
  }

  @Test
  void skipsReloadWhenHashMatchesAndPublishesWhenHashChanges() {
    HotKeyRule defaults = rule("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 100L, 0.0d);
    HotKeyRule users = rule("users", MatchType.PREFIX, "user:", 0, 0, 20L, 0.0d);
    RuleSet initial = RuleSet.of(List.of(users), defaults);
    RuleResolver resolver = new RuleResolver(initial, 16, metrics, WINDOW, reloadedSets::add);

    assertThat(resolver.reload(RuleSet.of(List.of(users), defaults))).isFalse();
    assertThat(resolver.reloadCount()).isZero();
    assertThat(reloadedSets).isEmpty();

    HotKeyRule updatedUsers = rule("users", MatchType.PREFIX, "user:", 0, 0, 40L, 0.0d);
    RuleSet next = RuleSet.of(List.of(updatedUsers), defaults);
    assertThat(resolver.reload(next)).isTrue();
    assertThat(resolver.reloadCount()).isEqualTo(1L);
    assertThat(resolver.ruleCount()).isEqualTo(1);
    assertThat(resolver.hash()).isEqualTo(next.hash());
    assertThat(resolver.ruleSet()).isSameAs(next);
    assertThat(reloadedSets).containsExactly(next);
  }

  @Test
  void retainsCountersForKeptIdsAndUnbindsAndReaddsRetiredIds() {
    HotKeyRule defaults = rule("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 100L, 0.0d);
    HotKeyRule users = rule("users", MatchType.PREFIX, "user:", 0, 0, 10L, 0.0d);
    HotKeyRule orders = rule("orders", MatchType.PREFIX, "order:", 0, 1, 10L, 0.0d);
    RuleResolver resolver = new RuleResolver(
      RuleSet.of(List.of(users, orders), defaults),
      16,
      metrics,
      WINDOW,
      reloadedSets::add
    );

    RuleBinding oldUsers = resolver.binding("users");
    oldUsers.recordMatch();
    oldUsers.recordPromotion();
    assertThat(registry.find(WorkerDetectionMetrics.METRIC_RULE_MATCHED).tag("rule", "orders").meter()).isNotNull();

    HotKeyRule usersV2 = rule("users", MatchType.PREFIX, "user:", 0, 0, 25L, 0.0d);
    assertThat(resolver.reload(RuleSet.of(List.of(usersV2), defaults))).isTrue();

    RuleBinding keptUsers = resolver.binding("users");
    keptUsers.recordMatch();
    assertThat(keptUsers.matches()).isEqualTo(2L);
    assertThat(keptUsers.promotions()).isEqualTo(1L);
    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_RULE_MATCHED).tag("rule", "users").functionCounter().count()
    ).isEqualTo(2.0d);
    assertThat(registry.find(WorkerDetectionMetrics.METRIC_RULE_MATCHED).tag("rule", "orders").meter()).isNull();
    assertThat(registry.find(WorkerDetectionMetrics.METRIC_RULE_PROMOTED).tag("rule", "orders").meter()).isNull();

    assertThat(resolver.reload(RuleSet.of(List.of(usersV2, orders), defaults))).isTrue();
    RuleBinding readdedOrders = resolver.binding("orders");
    readdedOrders.recordPromotion();
    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_RULE_PROMOTED).tag("rule", "orders").functionCounter().count()
    ).isEqualTo(1.0d);
  }

  @Test
  void reusesTrafficWindowOnlyWhenIdTypePatternAndShareStayActive() {
    HotKeyRule defaults = rule("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 100L, 0.0d);
    HotKeyRule users = rule("users", MatchType.PREFIX, "user:", 0, 0, 10L, 0.10d);
    RuleResolver resolver = new RuleResolver(RuleSet.of(List.of(users), defaults), 16, metrics, WINDOW, null);

    RuleBinding first = resolver.binding("users");
    first.recordTraffic(50L, 42L);
    SliceTotalWindow originalWindow = first.trafficWindow();
    assertThat(originalWindow).isNotNull();

    HotKeyRule retuned = rule("users", MatchType.PREFIX, "user:", 0, 0, 20L, 0.20d);
    assertThat(resolver.reload(RuleSet.of(List.of(retuned), defaults))).isTrue();
    RuleBinding second = resolver.binding("users");
    assertThat(second.trafficWindow()).isSameAs(originalWindow);
    assertThat(second.trafficSum(50L)).isEqualTo(42L);

    HotKeyRule changedPattern = rule("users", MatchType.PREFIX, "account:", 0, 0, 20L, 0.20d);
    assertThat(resolver.reload(RuleSet.of(List.of(changedPattern), defaults))).isTrue();
    RuleBinding third = resolver.binding("users");
    assertThat(third.trafficWindow()).isNotNull().isNotSameAs(originalWindow);
    assertThat(third.trafficSum(50L)).isZero();

    HotKeyRule changedType = rule("users", MatchType.REGEX, "account:", 0, 0, 20L, 0.20d);
    assertThat(resolver.reload(RuleSet.of(List.of(changedType), defaults))).isTrue();
    RuleBinding fourth = resolver.binding("users");
    assertThat(fourth.trafficWindow()).isNotNull().isNotSameAs(third.trafficWindow());

    HotKeyRule disabledShare = rule("users", MatchType.REGEX, "account:", 0, 0, 20L, 0.0d);
    assertThat(resolver.reload(RuleSet.of(List.of(disabledShare), defaults))).isTrue();
    assertThat(resolver.binding("users").trafficWindow()).isNull();
    assertThat(resolver.hasShareRules()).isFalse();
  }

  @Test
  void requiresWindowGeometryWhenReloadIntroducesShareRule() {
    HotKeyRule defaults = rule("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 100L, 0.0d);
    HotKeyRule share = rule("users", MatchType.PREFIX, "user:", 0, 0, 10L, 0.20d);
    RuleResolver resolver = new RuleResolver(RuleSet.of(List.of(), defaults), 16, metrics);

    assertThatThrownBy(() -> resolver.reload(RuleSet.of(List.of(share), defaults)))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("WindowGeometry");
    assertThat(resolver.reloadCount()).isZero();
    assertThat(resolver.ruleCount()).isZero();
  }

  private static HotKeyRule rule(
    String id,
    MatchType type,
    String pattern,
    int priority,
    int order,
    long hotCount,
    double hotShare
  ) {
    return new HotKeyRule(id, type, pattern, priority, order, hotCount, 0L, 0L, 60_000L, null, hotShare);
  }
}
