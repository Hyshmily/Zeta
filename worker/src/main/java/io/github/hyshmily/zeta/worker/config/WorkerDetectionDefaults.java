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

import java.util.LinkedHashMap;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.context.event.ApplicationEnvironmentPreparedEvent;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.ApplicationListener;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;

/**
 * Supplies the fallback detection rule when a deployment configures none.
 *
 * <p>The rule cannot live in the packaged {@code application.yml}. Spring merges configuration
 * sources <b>per leaf key</b>, so an operator who replaced the default rule with
 * {@code COOL_FOR_EXPIRE} still inherited that file's {@code cool-qps} and {@code low-qps-for} —
 * fields the selected strategy does not read — and the startup validator rejected the mixture. The
 * same file also made those two keys impossible to remove from a container, where only environment
 * variables are available and none of them can express "unset".
 *
 * <p>Injecting the block here instead keeps {@code java -jar zeta-worker.jar} runnable with no
 * detection configuration at all, and it never competes with an operator: the source is added with
 * the lowest precedence, and only when no {@code zeta.worker.detection.defaults.*} key exists.
 * A deployment that writes any of them — the complete rule, or a switch to {@code COOL_FOR_EXPIRE} —
 * owns the block outright, and {@link DetectionSettings} validates exactly what was written.
 *
 * <p>Registered on {@link SpringApplication} rather than as a bean: the decision must be made while
 * the environment is prepared, before {@code @ConfigurationProperties} binding freezes the block.
 */
@Slf4j
public final class WorkerDetectionDefaults implements ApplicationListener<ApplicationEnvironmentPreparedEvent> {

  /** The block this listener may fill, also the bind name the presence check uses. */
  static final String PREFIX = "zeta.worker.detection.defaults";

  /** The rule a Worker with no detection configuration runs: match-all, cool below 100 QPS for 30 s. */
  static final Map<String, Object> FALLBACK_RULE = fallbackRule();

  private static final String SOURCE_NAME = "zeta-worker-detection-defaults";

  @Override
  public void onApplicationEvent(ApplicationEnvironmentPreparedEvent event) {
    applyDefaults(event.getEnvironment());
  }

  /**
   * Adds {@link #FALLBACK_RULE} as the lowest-precedence source unless the deployment already named
   * any key of the block.
   *
   * @param environment the environment being prepared, before any configuration-properties binding
   */
  void applyDefaults(ConfigurableEnvironment environment) {
    if (Binder.get(environment).bind(PREFIX, WorkerProperties.Defaults.class).isBound()) {
      // The deployment owns the block. Validation reports an incomplete rule with its own name
      // instead of this listener silently completing a configuration the operator half-wrote.
      return;
    }
    environment.getPropertySources().addLast(new MapPropertySource(SOURCE_NAME, FALLBACK_RULE));
    log.info(
      "No {} configured: using hot-qps={}, cool={} (cool-qps={}, low-qps-for={})",
      PREFIX,
      FALLBACK_RULE.get(PREFIX + ".hot-qps"),
      FALLBACK_RULE.get(PREFIX + ".cool.strategy"),
      FALLBACK_RULE.get(PREFIX + ".cool.cool-qps"),
      FALLBACK_RULE.get(PREFIX + ".cool.low-qps-for")
    );
  }

  private static Map<String, Object> fallbackRule() {
    Map<String, Object> rule = new LinkedHashMap<>();
    rule.put(PREFIX + ".hot-qps", "1000");
    rule.put(PREFIX + ".cool.strategy", "COOL_FOR_LOW_QPS");
    rule.put(PREFIX + ".cool.cool-qps", "100");
    rule.put(PREFIX + ".cool.low-qps-for", "30s");
    return Map.copyOf(rule);
  }
}
