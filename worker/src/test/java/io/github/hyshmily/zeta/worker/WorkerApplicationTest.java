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
package io.github.hyshmily.zeta.worker;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.worker.config.WorkerRuntimeHints;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;

/** Verifies standalone Worker defaults stay isolated from the classpath root. */
@ZetaUnitTest
class WorkerApplicationTest {

  @Test
  void standaloneDefaultsStayOutOfClasspathRoot() {
    assertThat(WorkerApplication.class.getResource("/application.yml")).isNull();
    assertThat(WorkerApplication.class.getResource("/logback-spring.xml")).isNull();
    assertThat(WorkerApplication.class.getResource("/META-INF/zeta-worker/application.yml")).isNotNull();
    assertThat(WorkerApplication.class.getResource("/META-INF/zeta-worker/logback-spring.xml")).isNotNull();
  }

  @Test
  void loadStandaloneDefaultsReturnsYamlAndLoggingEntries() {
    Map<String, Object> defaults = WorkerApplication.loadStandaloneDefaults();
    assertThat(defaults)
      .containsEntry("zeta.worker.enabled", Boolean.TRUE)
      .containsEntry("server.port", 8080)
      .containsEntry("spring.application.name", "zeta-worker")
      .containsEntry("management.endpoints.web.exposure.include", "health,prometheus")
      .containsEntry("management.endpoint.health.probes.enabled", Boolean.TRUE)
      .containsEntry("logging.config", WorkerApplication.STANDALONE_LOGGING_CONFIG);
  }

  @Test
  void workerRuntimeHintsRegistersStandaloneDefaultsPattern() {
    RuntimeHints hints = new RuntimeHints();
    new WorkerRuntimeHints().registerHints(hints, WorkerApplicationTest.class.getClassLoader());
    assertThat(RuntimeHintsPredicates.resource().forResource("META-INF/zeta-worker/application.yml")).accepts(hints);
    assertThat(RuntimeHintsPredicates.resource().forResource("META-INF/zeta-worker/logback-spring.xml")).accepts(hints);
  }
}
