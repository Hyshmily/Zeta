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
import java.util.ArrayList;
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
    assertThat(settings.window().windowMs()).isEqualTo(1_000L);
    assertThat(settings.window().exact()).isTrue();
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

  @Test
  void mergesTenantOverridesForCoolingModesAndRejectsInvalidTenantKeys() {
    WorkerProperties base = new WorkerProperties();
    base.getDefaults().setHotQps(200);
    base.getDefaults().setCoolAfter(Duration.ofSeconds(15));

    WorkerProperties.TenantSpec inheritAll = new WorkerProperties.TenantSpec();
    DetectionSettings inherited = DetectionSettings.ofTenant("orders", base, inheritAll);
    assertThat(inherited.ruleSet().defaultRule().isExpire()).isTrue();
    assertThat(inherited.ruleSet().defaultRule().checkIntervalMs()).isEqualTo(15_000L);

    // Overriding coolQps against an expire-mode base switches to low-QPS mode without inheriting coolAfter.
    WorkerProperties.TenantSpec switchToLowQps = new WorkerProperties.TenantSpec();
    WorkerProperties.RuleDefaults lowQpsDefaults = new WorkerProperties.RuleDefaults();
    lowQpsDefaults.setCoolQps(20);
    lowQpsDefaults.setCoolFor(Duration.ofSeconds(4));
    switchToLowQps.setDefaults(lowQpsDefaults);
    DetectionSettings lowQps = DetectionSettings.ofTenant("cart_1", base, switchToLowQps);
    assertThat(lowQps.ruleSet().defaultRule().isExpire()).isFalse();
    assertThat(lowQps.ruleSet().defaultRule().lowQpsForMs()).isEqualTo(4_000L);

    // Overriding only coolAfter keeps coolAfter mode.
    WorkerProperties.TenantSpec overrideExpire = new WorkerProperties.TenantSpec();
    WorkerProperties.RuleDefaults expireDefaults = new WorkerProperties.RuleDefaults();
    expireDefaults.setCoolAfter(Duration.ofSeconds(8));
    overrideExpire.setDefaults(expireDefaults);
    DetectionSettings expired = DetectionSettings.ofTenant("pay-1", base, overrideExpire);
    assertThat(expired.ruleSet().defaultRule().isExpire()).isTrue();
    assertThat(expired.ruleSet().defaultRule().checkIntervalMs()).isEqualTo(8_000L);

    // Overriding hotQps alone keeps the base cooling mode verbatim.
    WorkerProperties.TenantSpec hotOnly = new WorkerProperties.TenantSpec();
    WorkerProperties.RuleDefaults hotOnlyDefaults = new WorkerProperties.RuleDefaults();
    hotOnlyDefaults.setHotQps(500);
    hotOnly.setDefaults(hotOnlyDefaults);
    DetectionSettings hotChanged = DetectionSettings.ofTenant("billing", base, hotOnly);
    assertThat(hotChanged.ruleSet().defaultRule().isExpire()).isTrue();
    assertThat(hotChanged.ruleSet().defaultRule().hotCount()).isEqualTo(hotChanged.window().toWindowCount(500));

    assertThatThrownBy(() -> DetectionSettings.ofTenant("bad tenant!", base, inheritAll))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("zeta.worker.tenants key");
  }

  @Test
  void rejectsInvalidTopLevelBoundsDurationsRulesAndSurgeRatios() {
    WorkerProperties invalid = new WorkerProperties();
    invalid.setMaxTrackedKeys(-2);
    invalid.setMaxHotKeys(0);
    invalid.getBroadcastRate().setHot(0);
    invalid.getBroadcastRate().setCool(0);
    invalid.setWindow(Duration.ZERO);
    invalid.setRules(null);
    assertThatThrownBy(() -> DetectionSettings.of(invalid))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("max-tracked-keys")
      .hasMessageContaining("max-hot-keys")
      .hasMessageContaining("broadcast-rate.hot")
      .hasMessageContaining("broadcast-rate.cool")
      .hasMessageContaining("window must be positive")
      .hasMessageContaining("rules must not be null");

    WorkerProperties badRules = new WorkerProperties();
    badRules.setWindow(Duration.ofSeconds(Long.MAX_VALUE));
    assertThatThrownBy(() -> DetectionSettings.of(badRules))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("maximum supported millisecond value");

    WindowGeometry geometry = WindowGeometry.of(1_000L, DetectionSettings.INTERNAL_SLICES);
    WorkerProperties.RuleDefaults badDefaults = new WorkerProperties.RuleDefaults();
    badDefaults.setHotQps(0);
    WorkerProperties.RuleSpec blankMatch = new WorkerProperties.RuleSpec();
    blankMatch.setMatch(" ");
    blankMatch.setHotQps(100);
    WorkerProperties.RuleSpec blankRegex = new WorkerProperties.RuleSpec();
    blankRegex.setMatch("regex:  ");
    blankRegex.setHotQps(100);
    WorkerProperties.RuleSpec badSurge = new WorkerProperties.RuleSpec();
    badSurge.setMatch("surge:*");
    badSurge.setHotQps(100);
    badSurge.setSurgeRatio(1.0d);
    WorkerProperties.RuleSpec shortCoolAfter = new WorkerProperties.RuleSpec();
    shortCoolAfter.setMatch("exp:*");
    shortCoolAfter.setHotQps(100);
    shortCoolAfter.setCoolAfter(Duration.ofMillis(500));
    WorkerProperties.RuleSpec badCoolFor = new WorkerProperties.RuleSpec();
    badCoolFor.setMatch("cf:*");
    badCoolFor.setHotQps(100);
    badCoolFor.setCoolQps(0);
    badCoolFor.setCoolFor(Duration.ofMillis(100));
    List<WorkerProperties.RuleSpec> specs = new ArrayList<>();
    specs.add(null);
    specs.add(blankMatch);
    specs.add(blankRegex);
    specs.add(badSurge);
    specs.add(shortCoolAfter);
    specs.add(badCoolFor);

    assertThatThrownBy(() -> DetectionSettings.resolveRuleSet(geometry, badDefaults, specs))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("hot-qps must be >= 1")
      .hasMessageContaining("rules[0] must not be null")
      .hasMessageContaining("blank match")
      .hasMessageContaining("blank regex match")
      .hasMessageContaining("surge-ratio must be finite and > 1.0")
      .hasMessageContaining("cool-after must be >= 1s")
      .hasMessageContaining("cool-qps must be >= 1");

    WorkerProperties.RuleDefaults okDefaults = new WorkerProperties.RuleDefaults();
    okDefaults.setHotQps(100);
    WorkerProperties.RuleSpec shortFor = new WorkerProperties.RuleSpec();
    shortFor.setId("short-for");
    shortFor.setMatch("sf:*");
    shortFor.setHotQps(100);
    shortFor.setCoolQps(10);
    shortFor.setCoolFor(Duration.ofMillis(500));
    assertThatThrownBy(() -> DetectionSettings.resolveRuleSet(geometry, okDefaults, List.of(shortFor)))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("cool-for");
    assertThatThrownBy(() -> DetectionSettings.resolveRuleSet(geometry, null, List.of()))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("defaults must not be null");
  }

  @Test
  void acceptsValidSurgeRatioAndWarnsOnRiskyCapacityConfigurations() {
    WorkerProperties props = new WorkerProperties();
    props.setWindow(Duration.ofMillis(1_003));
    props.setMaxTrackedKeys(10);
    props.setMaxHotKeys(5_000_000);
    props.getBroadcastRate().setHot(10);
    props.getBroadcastRate().setCool(10);
    props.getDefaults().setHotQps(5);
    props.getDefaults().setCoolQps(1);
    props.getDefaults().setSurgeRatio(2.5d);

    WorkerProperties.RuleSpec expire = new WorkerProperties.RuleSpec();
    expire.setId("expire-heavy");
    expire.setMatch("exp:*");
    expire.setHotQps(100);
    expire.setCoolAfter(Duration.ofSeconds(1));
    props.getRules().add(expire);

    DetectionSettings settings = DetectionSettings.of(props);
    assertThat(settings.ruleSet().defaultRule().surgeRatio()).isEqualTo(2.5d);
    assertThat(byId(settings, "expire-heavy").isExpire()).isTrue();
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
