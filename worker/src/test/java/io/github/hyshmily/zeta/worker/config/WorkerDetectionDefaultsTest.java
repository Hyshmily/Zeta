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

import io.github.hyshmily.zeta.worker.detection.rule.CoolStrategy;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

/**
 * The packaged configuration must not pre-empt an operator's default rule: Spring merges sources per
 * leaf key, so the shipped {@code cool-qps}/{@code low-qps-for} would survive a switch to
 * {@code COOL_FOR_EXPIRE} and fail startup. The fallback is injected only into an empty block.
 */
class WorkerDetectionDefaultsTest {

  private static final String PREFIX = WorkerDetectionDefaults.PREFIX;

  @Test
  void anEmptyDeploymentGetsTheFallbackRule() {
    StandardEnvironment environment = new StandardEnvironment();

    new WorkerDetectionDefaults().applyDefaults(environment);

    WorkerProperties.Defaults defaults = bindDefaults(environment);
    assertThat(defaults.getHotQps()).isEqualTo(1_000);
    assertThat(defaults.getCool()).isNotNull();
    assertThat(defaults.getCool().getStrategy()).isEqualTo(CoolStrategy.COOL_FOR_LOW_QPS);
    assertThat(defaults.getCool().getCoolQps()).isEqualTo(100);
    assertThat(defaults.getCool().getLowQpsFor()).isEqualTo(Duration.ofSeconds(30));
  }

  /**
   * A deployment that names any part of the block owns it: completing a half-written rule here would
   * hide the operator's mistake inside a fallback instead of reporting it.
   */
  @Test
  void aDeploymentThatConfiguresAnyPartOfTheBlockIsNotCompleted() {
    StandardEnvironment environment = environmentWith(
      Map.of(
        PREFIX + ".hot-qps",
        "5000",
        PREFIX + ".cool.strategy",
        "COOL_FOR_EXPIRE",
        PREFIX + ".cool.cool-after",
        "10m"
      )
    );

    new WorkerDetectionDefaults().applyDefaults(environment);

    assertThat(environment.getPropertySources().contains("zeta-worker-detection-defaults")).isFalse();
    assertThat(environment.getProperty(PREFIX + ".cool.cool-qps")).isNull();
    WorkerProperties.Defaults defaults = bindDefaults(environment);
    assertThat(defaults.getCool().getStrategy()).isEqualTo(CoolStrategy.COOL_FOR_EXPIRE);
    assertThat(defaults.getCool().getCoolQps()).isNull();
  }

  /**
   * The strategy the merged configuration used to break on now validates untouched: with no shipped
   * {@code cool-qps}/{@code low-qps-for} to inherit, {@code COOL_FOR_EXPIRE} is simply its own rule.
   */
  @Test
  void aCoolForExpireDefaultRuleResolvesWithoutInheritedLowQpsFields() {
    StandardEnvironment environment = environmentWith(
      Map.of(
        PREFIX + ".hot-qps",
        "5000",
        PREFIX + ".cool.strategy",
        "COOL_FOR_EXPIRE",
        PREFIX + ".cool.cool-after",
        "10m"
      )
    );
    new WorkerDetectionDefaults().applyDefaults(environment);
    WorkerProperties properties = Binder.get(environment).bind("zeta.worker", WorkerProperties.class).get();

    DetectionSettings settings = DetectionSettings.of(properties);

    HotKeyRule defaultRule = settings.ruleSet().defaultRule();
    assertThat(defaultRule.isExpire()).isTrue();
    assertThat(defaultRule.checkIntervalMs()).as("COOL_FOR_EXPIRE stores its lifetime here").isEqualTo(600_000L);
  }

  private static StandardEnvironment environmentWith(Map<String, Object> properties) {
    StandardEnvironment environment = new StandardEnvironment();
    environment.getPropertySources().addFirst(new MapPropertySource("operator", properties));
    return environment;
  }

  private static WorkerProperties.Defaults bindDefaults(StandardEnvironment environment) {
    return Binder.get(environment).bind(PREFIX, WorkerProperties.Defaults.class).get();
  }

  /**
   * The packaged file must not declare any rule leaf key: a merged source that sets
   * {@code cool-qps} survives a {@code COOL_FOR_EXPIRE} override and fails startup.
   */
  @Test
  void thePackagedConfigurationDeclaresNoRuleLeafKey() throws Exception {
    try (var stream = getClass().getClassLoader().getResourceAsStream("application.yml")) {
      assertThat(stream).isNotNull();
      String packaged = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
      assertThat(packaged).doesNotContain("hot-qps:").doesNotContain("cool-qps:").doesNotContain("low-qps-for:");
    }
  }
}
