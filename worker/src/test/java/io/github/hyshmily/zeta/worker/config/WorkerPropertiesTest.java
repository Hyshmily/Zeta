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

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.BindException;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.PropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ByteArrayResource;

/** Binding and validation contracts for flattened {@link WorkerProperties}. */
@ZetaUnitTest
class WorkerPropertiesTest {

  @Test
  void bindsFlattenedDurationAndRateProperties() {
    WorkerProperties properties = bind(
      Map.ofEntries(
        Map.entry("zeta.worker.max-tracked-keys", "-1"),
        Map.entry("zeta.worker.max-hot-keys", "2500"),
        Map.entry("zeta.worker.detection-enabled", "false"),
        Map.entry("zeta.worker.window", "2s"),
        Map.entry("zeta.worker.heartbeat-interval", "500ms"),
        Map.entry("zeta.worker.broadcast-rate.hot", "800"),
        Map.entry("zeta.worker.broadcast-rate.cool", "900"),
        Map.entry("zeta.worker.defaults.hot-qps", "500"),
        Map.entry("zeta.worker.defaults.hot-share", "0.15"),
        Map.entry("zeta.worker.defaults.cool-after", "10s"),
        Map.entry("zeta.worker.rules-file", "/etc/zeta/rules.yml"),
        Map.entry("zeta.worker.shutdown-drain-delay", "3s")
      )
    );

    assertThat(properties.getMaxTrackedKeys()).isEqualTo(-1);
    assertThat(properties.getMaxHotKeys()).isEqualTo(2_500);
    assertThat(properties.isDetectionEnabled()).isFalse();
    assertThat(properties.getWindow()).isEqualTo(Duration.ofSeconds(2));
    assertThat(properties.getHeartbeatInterval()).isEqualTo(Duration.ofMillis(500));
    assertThat(properties.getRulesFile()).isEqualTo("/etc/zeta/rules.yml");
    assertThat(properties.getShutdownDrainDelay()).isEqualTo(Duration.ofSeconds(3));
    assertThat(properties.shutdownDrainDelayMillis()).isEqualTo(3_000L);
    assertThat(properties.isShutdownDrainDelayValid()).isTrue();
    assertThat(properties.getBroadcastRate().getHot()).isEqualTo(800);
    assertThat(properties.getBroadcastRate().getCool()).isEqualTo(900);
    assertThat(properties.getDefaults().getHotQps()).isEqualTo(500);
    assertThat(properties.getDefaults().getHotShare()).isEqualTo(0.15d);
    assertThat(properties.getDefaults().getCoolAfter()).isEqualTo(Duration.ofSeconds(10));
    assertThat(properties.isWindowValid()).isTrue();
    assertThat(properties.isHeartbeatIntervalValid()).isTrue();
  }

  @Test
  void rejectsNegativeShutdownDrainDelayIncludingSubMillisecond() {
    WorkerProperties properties = new WorkerProperties();
    assertThat(properties.isShutdownDrainDelayValid()).isTrue();
    assertThat(properties.shutdownDrainDelayMillis()).isZero();

    properties.setShutdownDrainDelay(Duration.ofMillis(-1));
    assertThat(properties.isShutdownDrainDelayValid()).isFalse();

    properties.setShutdownDrainDelay(Duration.ofNanos(-1));
    assertThat(properties.isShutdownDrainDelayValid()).isFalse();

    properties.setShutdownDrainDelay(Duration.ofSeconds(Long.MAX_VALUE));
    assertThat(properties.isShutdownDrainDelayValid()).isFalse();
  }

  @Test
  void bindsAndValidatesTenantAllowedClientIdentities() {
    WorkerProperties bound = bind(
      Map.of(
        "zeta.worker.tenants.orders.allowed-client-identities[0]",
        "dns:*.orders.svc.cluster.local",
        "zeta.worker.tenants.orders.allowed-client-identities[1]",
        "cn:zeta-test-app"
      )
    );
    assertThat(bound.getTenants().get("orders").getAllowedClientIdentities()).containsExactly(
      "dns:*.orders.svc.cluster.local",
      "cn:zeta-test-app"
    );
    assertThat(bound.isTenantsValid()).isTrue();

    WorkerProperties invalid = new WorkerProperties();
    WorkerProperties.TenantSpec bad = new WorkerProperties.TenantSpec();
    bad.setAllowedClientIdentities(List.of("foo*.orders.svc"));
    invalid.getTenants().put("orders", bad);
    assertThat(invalid.isTenantsValid()).isFalse();

    WorkerProperties invalidToken = new WorkerProperties();
    WorkerProperties.TenantSpec blankToken = new WorkerProperties.TenantSpec();
    blankToken.setAuthTokens(List.of("ok", "   "));
    invalidToken.getTenants().put("orders", blankToken);
    assertThat(invalidToken.isTenantsValid()).isFalse();
  }

  @Test
  void rejectsIntervalsBelow100msAndEmptyNestedBlocks() throws Exception {
    WorkerProperties properties = new WorkerProperties();
    properties.setWindow(Duration.ofMillis(99));
    properties.setHeartbeatInterval(Duration.ofMillis(50));
    assertThat(properties.isWindowValid()).isFalse();
    assertThat(properties.isHeartbeatIntervalValid()).isFalse();

    StandardEnvironment environment = yaml("zeta:\n  worker:\n    broadcast-rate:\n");
    assertThatThrownBy(() -> bind(environment))
      .isInstanceOf(BindException.class)
      .hasMessageContaining("zeta.worker.broadcast-rate");
  }

  @Test
  void omitsValidationGettersFromJsonAndRejectsNullNodeIdOrEpochFile() throws Exception {
    WorkerProperties properties = new WorkerProperties();
    String json = new ObjectMapper().findAndRegisterModules().writeValueAsString(properties);
    assertThat(json)
      .doesNotContain("windowValid")
      .doesNotContain("heartbeatIntervalValid")
      .doesNotContain("shutdownDrainDelayValid");

    properties.setNodeId(null);
    properties.setEpochFile(null);
    try (ValidatorFactory factory = Validation.buildDefaultValidatorFactory()) {
      Validator validator = factory.getValidator();
      assertThat(validator.validate(properties))
        .extracting(v -> v.getPropertyPath().toString())
        .contains("nodeId", "epochFile");
    }
  }

  private static StandardEnvironment yaml(String document) throws Exception {
    List<PropertySource<?>> loaded = new YamlPropertySourceLoader().load(
      "empty-block",
      new ByteArrayResource(document.getBytes(StandardCharsets.UTF_8))
    );
    StandardEnvironment environment = new StandardEnvironment();
    environment.getPropertySources().addFirst(loaded.get(0));
    return environment;
  }

  private static WorkerProperties bind(Map<String, Object> source) {
    StandardEnvironment environment = new StandardEnvironment();
    environment.getPropertySources().addFirst(new MapPropertySource("test", source));
    return bind(environment);
  }

  private static WorkerProperties bind(StandardEnvironment environment) {
    return Binder.get(environment).bind("zeta.worker", WorkerProperties.class).get();
  }
}
