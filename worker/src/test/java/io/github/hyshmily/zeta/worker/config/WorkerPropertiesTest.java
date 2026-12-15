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

import java.nio.charset.StandardCharsets;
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

/**
 * The nested blocks are bound into live final instances: a configuration override must still reach
 * them, and an empty block must not be able to replace one with {@code null}.
 */
class WorkerPropertiesTest {

  @Test
  void nestedBlocksBindThroughTheirFinalInstances() {
    WorkerProperties properties = bind(
      Map.of(
        "zeta.worker.broadcast.hot-burst",
        "3",
        "zeta.worker.report-consumer.staleness-threshold-ms",
        "250",
        "zeta.worker.heartbeat.ping-interval-ms",
        "2000"
      )
    );

    assertThat(properties.getBroadcast().getHotBurst()).isEqualTo(3);
    assertThat(properties.getReportConsumer().getStalenessThresholdMs()).isEqualTo(250L);
    assertThat(properties.getHeartbeat().getPingIntervalMs()).isEqualTo(2_000);
  }

  /**
   * An empty block in YAML binds nothing for its group. With a mutable field it replaced the live
   * instance with {@code null}, Bean Validation skipped the value, and the first bean reader died
   * with a bare {@code NullPointerException} during context creation. A final field makes that
   * replacement impossible: the binding is refused with the property named.
   */
  @Test
  void anEmptyBlockCannotReplaceTheNestedInstanceWithNull() throws Exception {
    StandardEnvironment environment = yaml("zeta:\n  worker:\n    broadcast:\n");

    assertThatThrownBy(() -> bind(environment))
      .isInstanceOf(BindException.class)
      .hasMessageContaining("zeta.worker.broadcast");
  }

  @Test
  void anEmptyDetectionBlockIsRejectedLikeEveryOtherFinalNest() throws Exception {
    StandardEnvironment environment = yaml("zeta:\n  worker:\n    detection:\n");

    assertThatThrownBy(() -> bind(environment))
      .isInstanceOf(BindException.class)
      .hasMessageContaining("zeta.worker.detection");
  }

  private static StandardEnvironment yaml(String document) throws Exception {
    List<PropertySource<?>> loaded = new YamlPropertySourceLoader().load(
      "empty-block",
      new ByteArrayResource(document.getBytes(StandardCharsets.UTF_8))
    );
    StandardEnvironment environment = new StandardEnvironment();
    // The real source order: the document is loaded first, the system properties stay behind it.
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
