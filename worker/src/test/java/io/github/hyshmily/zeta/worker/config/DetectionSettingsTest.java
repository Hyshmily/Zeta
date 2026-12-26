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
package io.github.hyshmily.zeta.worker.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Unit tests for flattened {@link DetectionSettings} validation, cooling inference, and match grammar. */
@ZetaUnitTest
class DetectionSettingsTest {

  @Test
  void defaultPropertiesResolveLowQpsDefaultsAndInternalConstants() {
    WorkerProperties props = new WorkerProperties();
    DetectionSettings settings = DetectionSettings.of(props);

    assertThat(settings.enabled()).isTrue();
    assertThat(settings.window().alignedSlices()).isEqualTo(DetectionSettings.INTERNAL_SLICES);
    assertThat(settings.retentionMs()).isEqualTo(15_000L);
    assertThat(settings.sweepIntervalMs()).isEqualTo(15_000L);
    assertThat(settings.maxHotKeys()).isEqualTo(10_000);
    assertThat(settings.maxHotBroadcastsPerSecond()).isEqualTo(5_000);
    assertThat(settings.maxCoolBroadcastsPerSecond()).isEqualTo(5_000);
    assertThat(settings.maxTrackedKeys()).isBetween(10_000L, 1_000_000L);
    assertThat(settings.coolingThreads()).isBetween(2, 8);
    assertThat(Integer.bitCount(settings.coolingThreads())).isEqualTo(1);

    HotKeyRule defaultRule = settings.ruleSet().defaultRule();
    assertThat(defaultRule.isExpire()).isFalse();
    assertThat(defaultRule.hotCount()).isEqualTo(settings.window().toWindowCount(1_000));
    assertThat(defaultRule.coolCount()).isEqualTo(settings.window().toWindowCount(100));
    assertThat(defaultRule.lowQpsForMs()).isEqualTo(30_000L);
    assertThat(defaultRule.checkIntervalMs()).isEqualTo(settings.window().windowMs());
  }

  @Test
  void maxTrackedKeysSupportsAutoExplicitAndUnlimitedModes() {
    WindowGeometry geometry = WindowGeometry.of(1_000L, 16);
    assertThat(DetectionSettings.resolveMaxTrackedKeys(-1, geometry)).isZero();
    assertThat(DetectionSettings.resolveMaxTrackedKeys(42_000, geometry)).isEqualTo(42_000L);
    assertThat(DetectionSettings.resolveMaxTrackedKeys(0, geometry)).isBetween(10_000L, 1_000_000L);
  }

  @Test
  void parsesUnifiedMatchGrammarAndInfersCoolingModes() {
    WorkerProperties props = new WorkerProperties();
    props.getDefaults().setCoolAfter(Duration.ofSeconds(10));

    WorkerProperties.RuleSpec regex = new WorkerProperties.RuleSpec();
    regex.setId("r-regex");
    regex.setMatch("regex:^sku:[0-9]+$");
    regex.setHotQps(200);

    WorkerProperties.RuleSpec prefix = new WorkerProperties.RuleSpec();
    prefix.setId("r-prefix");
    prefix.setMatch("user:*");
    prefix.setHotQps(300);
    prefix.setCoolQps(50);
    prefix.setCoolFor(Duration.ofSeconds(5));

    WorkerProperties.RuleSpec exact = new WorkerProperties.RuleSpec();
    exact.setId("r-exact");
    exact.setMatch("literal:a*b");
    exact.setHotQps(100);
    exact.setCoolAfter(Duration.ofSeconds(20));

    props.getRules().add(regex);
    props.getRules().add(prefix);
    props.getRules().add(exact);

    DetectionSettings settings = DetectionSettings.of(props);
    assertThat(settings.ruleSet().defaultRule().isExpire()).isTrue();
    assertThat(settings.ruleSet().defaultRule().checkIntervalMs()).isEqualTo(10_000L);

    HotKeyRule foundRegex = byId(settings, "r-regex");
    assertThat(foundRegex.type()).isEqualTo(MatchType.REGEX);
    assertThat(foundRegex.pattern()).isEqualTo("^sku:[0-9]+$");
    assertThat(foundRegex.isExpire()).isFalse();
    assertThat(foundRegex.coolCount()).isEqualTo(settings.window().toWindowCount(20));
    assertThat(foundRegex.lowQpsForMs()).isEqualTo(30_000L);

    HotKeyRule foundPrefix = byId(settings, "r-prefix");
    assertThat(foundPrefix.type()).isEqualTo(MatchType.PREFIX);
    assertThat(foundPrefix.pattern()).isEqualTo("user:");
    assertThat(foundPrefix.coolCount()).isEqualTo(settings.window().toWindowCount(50));
    assertThat(foundPrefix.lowQpsForMs()).isEqualTo(5_000L);

    HotKeyRule foundExact = byId(settings, "r-exact");
    assertThat(foundExact.type()).isEqualTo(MatchType.EXACT);
    assertThat(foundExact.pattern()).isEqualTo("literal:a*b");
    assertThat(foundExact.isExpire()).isTrue();
    assertThat(foundExact.checkIntervalMs()).isEqualTo(20_000L);
  }

  @Test
  void rejectsMixedCoolingFieldsMissingHotQpsAndShortWindow() {
    WorkerProperties mixed = new WorkerProperties();
    mixed.getDefaults().setCoolAfter(Duration.ofSeconds(5));
    mixed.getDefaults().setCoolQps(10);
    assertThatThrownBy(() -> DetectionSettings.of(mixed))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("cannot combine cool-after");

    WorkerProperties missingHot = new WorkerProperties();
    WorkerProperties.RuleSpec badRule = new WorkerProperties.RuleSpec();
    badRule.setId("no-hot");
    badRule.setMatch("item:*");
    missingHot.getRules().add(badRule);
    assertThatThrownBy(() -> DetectionSettings.of(missingHot))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("hot-qps is required");

    WorkerProperties shortWindow = new WorkerProperties();
    shortWindow.setWindow(Duration.ofMillis(50));
    assertThatThrownBy(() -> DetectionSettings.of(shortWindow))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining(">= 100ms");

    WorkerProperties bareWildcard = new WorkerProperties();
    WorkerProperties.RuleSpec star = new WorkerProperties.RuleSpec();
    star.setId("star");
    star.setMatch("*");
    star.setHotQps(100);
    bareWildcard.getRules().add(star);
    assertThatThrownBy(() -> DetectionSettings.of(bareWildcard))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("blank prefix");
  }

  @Test
  void rejectsInvertedHysteresisBandDuplicateIdsAndInvalidRegex() {
    WorkerProperties props = new WorkerProperties();
    props.getDefaults().setHotQps(100);
    props.getDefaults().setCoolQps(100);

    WorkerProperties.RuleSpec dup1 = new WorkerProperties.RuleSpec();
    dup1.setId("dup");
    dup1.setMatch("a");
    dup1.setHotQps(100);
    WorkerProperties.RuleSpec dup2 = new WorkerProperties.RuleSpec();
    dup2.setId("dup");
    dup2.setMatch("b");
    dup2.setHotQps(100);
    WorkerProperties.RuleSpec badRegex = new WorkerProperties.RuleSpec();
    badRegex.setId("bad-regex");
    badRegex.setMatch("regex:[unclosed");
    badRegex.setHotQps(100);
    props.getRules().add(dup1);
    props.getRules().add(dup2);
    props.getRules().add(badRegex);

    assertThatThrownBy(() -> DetectionSettings.of(props))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("coolCount")
      .hasMessageContaining("duplicated")
      .hasMessageContaining("invalid regex");
  }

  @Test
  void resolvesHotShareWithoutInheritingDefaultShareOntoExplicitRules() {
    WorkerProperties props = new WorkerProperties();
    props.getDefaults().setHotQps(100);
    props.getDefaults().setHotShare(0.25d);

    WorkerProperties.RuleSpec shareRule = new WorkerProperties.RuleSpec();
    shareRule.setId("prefix-share");
    shareRule.setMatch("item:*");
    shareRule.setHotQps(200);
    shareRule.setHotShare(0.10d);

    WorkerProperties.RuleSpec staticRule = new WorkerProperties.RuleSpec();
    staticRule.setId("prefix-static");
    staticRule.setMatch("order:*");
    staticRule.setHotQps(200);

    props.getRules().add(shareRule);
    props.getRules().add(staticRule);

    DetectionSettings settings = DetectionSettings.of(props);
    assertThat(settings.ruleSet().defaultRule().hotShare()).isEqualTo(0.25d);
    assertThat(byId(settings, "prefix-share").hotShare()).isEqualTo(0.10d);
    assertThat(byId(settings, "prefix-static").hotShare()).isZero();
    assertThat(byId(settings, "prefix-static").hasShare()).isFalse();
  }

  @Test
  void resolveRuleSetValidatesHotShareBoundsAndRejectsExactShare() {
    WindowGeometry geometry = WindowGeometry.of(1_000L, DetectionSettings.INTERNAL_SLICES);
    WorkerProperties.RuleDefaults defaults = new WorkerProperties.RuleDefaults();
    defaults.setHotQps(100);

    for (double badShare : new double[] { 0.0d, -0.1d, 1.01d, Double.NaN, Double.POSITIVE_INFINITY }) {
      WorkerProperties.RuleSpec invalid = new WorkerProperties.RuleSpec();
      invalid.setId("bad-share");
      invalid.setMatch("item:*");
      invalid.setHotQps(100);
      invalid.setHotShare(badShare);
      assertThatThrownBy(() -> DetectionSettings.resolveRuleSet(geometry, defaults, List.of(invalid)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("hot-share must be finite and in (0.0, 1.0]");
    }

    WorkerProperties.RuleSpec exactShare = new WorkerProperties.RuleSpec();
    exactShare.setId("exact-share");
    exactShare.setMatch("sku:42");
    exactShare.setHotQps(100);
    exactShare.setHotShare(0.5d);
    assertThatThrownBy(() -> DetectionSettings.resolveRuleSet(geometry, defaults, List.of(exactShare)))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("not supported on exact rules");
  }

  private static HotKeyRule byId(DetectionSettings settings, String id) {
    return settings
      .ruleSet()
      .rules()
      .stream()
      .filter(r -> id.equals(r.id()))
      .findFirst()
      .orElseThrow();
  }
}
