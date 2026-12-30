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

import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.worker.config.DetectionSettings;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Contracts for {@link RuleResolver} mutations: validation, promote/discard, window continuity, and override reset. */
@ZetaContractTest
class RuleAdminTest {

  private static final WindowGeometry WINDOW = WindowGeometry.of(1_000L, 8);
  private static final HotKeyRule DEFAULTS = new HotKeyRule(
    "defaults",
    MatchType.REGEX,
    ".*",
    Integer.MIN_VALUE,
    -1,
    100L,
    10L,
    5_000L,
    1_000L,
    null,
    0.0d,
    0.0d,
    HotKeyRule.Mode.ACTIVE
  );

  private static final RuleResolver.RuleCompiler COMPILER = (payload, order) ->
    DetectionSettings.resolveSingleRule(WINDOW, DetectionSettings.parseRuleSpec(payload), order);

  private SimpleMeterRegistry meterRegistry;
  private WorkerDetectionMetrics metrics;
  private RuleResolver resolver;
  private ShadowTracker shadow;

  @BeforeEach
  void setUp() {
    meterRegistry = new SimpleMeterRegistry();
    metrics = new WorkerDetectionMetrics(meterRegistry, "orders");
    HotKeyRule existingActive = new HotKeyRule(
      "prod-active",
      MatchType.PREFIX,
      "prod:",
      0,
      0,
      100L,
      10L,
      5_000L,
      1_000L,
      null,
      0.0d,
      0.0d,
      HotKeyRule.Mode.ACTIVE
    );
    shadow = new ShadowTracker(16);
    resolver = new RuleResolver(RuleSet.of(List.of(existingActive), DEFAULTS), 16, metrics, WINDOW, null, 0L, shadow);
  }

  @AfterEach
  void tearDown() {
    meterRegistry.close();
  }

  @Test
  void promoteSwapsMetersResetsCountersAndReusesTrafficWindowAndSurgeTracker() {
    RuleResolver.MutationResult upserted = resolver.upsert(
      Map.of(
        "id",
        "prod-v2",
        "match",
        "prod:*",
        "hot-qps",
        50,
        "hot-share",
        0.15d,
        "surge-ratio",
        2.5d,
        "cool-for",
        "3s",
        "mode",
        "SHADOW"
      ),
      COMPILER
    );
    assertThat(upserted.changed()).isTrue();
    assertThat(upserted.mode()).isEqualTo(HotKeyRule.Mode.SHADOW);
    assertThat(upserted.runtimeOverride()).isTrue();
    assertThat(upserted.persisted()).isFalse();

    RuleBinding shadowBinding = resolver.binding("prod-v2");
    assertThat(shadowBinding).isNotNull();
    SliceTotalWindow originalWindow = shadowBinding.trafficWindow();
    SurgeTracker originalSurge = shadowBinding.surgeTracker();
    shadowBinding.recordTraffic(40L, 120L);
    shadowBinding.recordMatch();
    shadow.promote("prod:42", shadowBinding, resolver.current());
    assertThat(
      meterRegistry.find(WorkerDetectionMetrics.METRIC_SHADOW_ACTIVE).tag("rule", "prod-v2").meter()
    ).isNotNull();
    assertThat(meterRegistry.find(WorkerDetectionMetrics.METRIC_RULE_PROMOTED).tag("rule", "prod-v2").meter()).isNull();

    RuleResolver.MutationResult promoted = resolver.promote("prod-v2", true);
    assertThat(promoted.changed()).isTrue();
    assertThat(promoted.mode()).isEqualTo(HotKeyRule.Mode.ACTIVE);
    assertThat(promoted.replacedActiveRuleIds()).containsExactly("prod-active");
    assertThat(promoted.runtimeOverride()).isTrue();
    assertThat(promoted.persisted()).isFalse();
    assertThat(resolver.binding("prod-active")).isNull();
    assertThat(shadow.isHot("prod:42")).isFalse();

    RuleBinding activeBinding = resolver.binding("prod-v2");
    assertThat(activeBinding).isNotNull();
    assertThat(activeBinding.isShadow()).isFalse();
    assertThat(activeBinding.matches()).isZero();
    assertThat(activeBinding.promotions()).isZero();
    assertThat(activeBinding.trafficWindow()).isSameAs(originalWindow);
    assertThat(activeBinding.surgeTracker()).isSameAs(originalSurge);
    assertThat(activeBinding.trafficSum(40L)).isEqualTo(120L);

    assertThat(meterRegistry.find(WorkerDetectionMetrics.METRIC_SHADOW_ACTIVE).tag("rule", "prod-v2").meter()).isNull();
    assertThat(
      meterRegistry.find(WorkerDetectionMetrics.METRIC_SHADOW_PROMOTED).tag("rule", "prod-v2").meter()
    ).isNull();
    assertThat(
      meterRegistry.find(WorkerDetectionMetrics.METRIC_SHADOW_WINDOW_TOTAL).tag("rule", "prod-v2").meter()
    ).isNull();
    assertThat(
      meterRegistry.get(WorkerDetectionMetrics.METRIC_RULE_PROMOTED).tag("rule", "prod-v2").functionCounter().count()
    ).isZero();
    assertThat(
      meterRegistry.find(WorkerDetectionMetrics.METRIC_RULE_WINDOW_TOTAL).tag("rule", "prod-v2").meter()
    ).isNotNull();
  }

  @Test
  void promoteWithReplaceMatchingActiveFalseKeepsExistingActiveRule() {
    resolver.upsert(Map.of("id", "prod-keep", "match", "prod:*", "hot-qps", 40, "mode", "SHADOW"), COMPILER);

    RuleResolver.MutationResult promoted = resolver.promote("prod-keep", false);
    assertThat(promoted.replacedActiveRuleIds()).isEmpty();
    assertThat(resolver.binding("prod-active")).isNotNull();
    assertThat(resolver.binding("prod-keep").isShadow()).isFalse();
  }

  @Test
  void discardRemovesShadowRefusesActiveAndMatchingFileReloadClearsRuntimeOverride() {
    RuleSet original = resolver.ruleSet();
    resolver.upsert(Map.of("id", "temp-shadow", "match", "tmp:*", "hot-qps", 20, "mode", "SHADOW"), COMPILER);
    assertThat(resolver.isRuntimeOverride()).isTrue();

    RuleResolver.MutationResult discarded = resolver.discard("temp-shadow");
    assertThat(discarded.changed()).isTrue();
    assertThat(resolver.binding("temp-shadow")).isNull();
    assertThat(resolver.isRuntimeOverride()).isTrue();
    assertThat(resolver.hash()).isEqualTo(original.hash());

    // Non-override reload with identical hash must still clear runtimeOverride.
    assertThat(resolver.reload(original, false)).isFalse();
    assertThat(resolver.isRuntimeOverride()).isFalse();

    assertThatThrownBy(() -> resolver.discard("prod-active"))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("ACTIVE");
    assertThatThrownBy(() -> resolver.discard("defaults"))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("default");
    assertThatThrownBy(() -> resolver.promote("prod-active", true))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("already ACTIVE");
  }

  @Test
  void upsertEnforcesSingleValidationBoundaryAndPreservesOrderOnUpdate() {
    assertThatThrownBy(() -> resolver.upsert(Map.of("id", "bad", "match", "x:*", "hot-qps", 10, "bogus", 1), COMPILER))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("unknown rule field");
    assertThatThrownBy(() ->
      resolver.upsert(Map.of("id", "bad", "match", "x:*", "hot-qps", 10, "mode", "GHOST"), COMPILER)
    )
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("ACTIVE or SHADOW");
    assertThatThrownBy(() ->
      resolver.upsert(Map.of("id", "bad", "match", "exact", "hot-qps", 10, "hot-share", 0.2d), COMPILER)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("hot-share");
    assertThatThrownBy(() -> resolver.upsert(Map.of("id", "defaults", "match", ".*", "hot-qps", 50), COMPILER))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("reserved");

    resolver.upsert(Map.of("id", "s1", "match", "s:*", "hot-qps", 20, "mode", "SHADOW"), COMPILER);
    int originalOrder = resolver.binding("s1").rule().order();
    resolver.upsert(Map.of("id", "s1", "match", "s:*", "hot-qps", 30, "mode", "SHADOW"), COMPILER);
    assertThat(resolver.binding("s1").rule().order()).isEqualTo(originalOrder);
    assertThat(resolver.binding("s1").rule().hotCount()).isEqualTo(30L);

    // Omitted mode defaults to SHADOW; ACTIVE mode and overwriting ACTIVE rule ids are rejected.
    RuleResolver.MutationResult defaulted = resolver.upsert(
      Map.of("id", "s-default", "match", "d:*", "hot-qps", 15),
      COMPILER
    );
    assertThat(defaulted.mode()).isEqualTo(HotKeyRule.Mode.SHADOW);
    assertThatThrownBy(() ->
      resolver.upsert(Map.of("id", "bad-act", "match", "a:*", "hot-qps", 10, "mode", "ACTIVE"), COMPILER)
    )
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("SHADOW");
    assertThatThrownBy(() ->
      resolver.upsert(Map.of("id", "prod-active", "match", "prod:*", "hot-qps", 10, "mode", "SHADOW"), COMPILER)
    )
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("ACTIVE rule 'prod-active'");
  }
}
