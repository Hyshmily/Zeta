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
package io.github.hyshmily.zeta.transport.grpc.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.utility.DockerImageName;

/** Unit tests validating {@link ZetaWorkerContainer} configuration without a Docker daemon. */
@ZetaUnitTest
class ZetaWorkerContainerTest {

  @Test
  void configuresDefaultImageAndExposedPorts() {
    try (ZetaWorkerContainer container = new ZetaWorkerContainer()) {
      assertThat(container.getImage().toString()).contains("imageName=" + ZetaWorkerContainer.DEFAULT_IMAGE + ",");
      assertThat(container.getExposedPorts()).containsExactlyInAnyOrder(
        ZetaWorkerContainer.GRPC_PORT,
        ZetaWorkerContainer.MANAGEMENT_PORT
      );
    }
  }

  @Test
  void resolvesBareTagAndFullImageReferences() {
    try (
      ZetaWorkerContainer byTag = new ZetaWorkerContainer("2.1.0");
      ZetaWorkerContainer byFullName = new ZetaWorkerContainer("registry.internal/team/zeta-worker:dev");
      ZetaWorkerContainer byParsed = new ZetaWorkerContainer(DockerImageName.parse("example.com/zeta-worker:custom"))
    ) {
      assertThat(byTag.getImage().toString()).contains("imageName=ghcr.io/hyshmily/zeta-worker:2.1.0,");
      assertThat(byFullName.getImage().toString()).contains("imageName=registry.internal/team/zeta-worker:dev,");
      assertThat(byParsed.getImage().toString()).contains("imageName=example.com/zeta-worker:custom,");
    }
  }

  @Test
  void appliesAppNameAuthTokenAndRulesFileMount(@TempDir Path dir) throws Exception {
    Path rules = dir.resolve("application.yml");
    Files.writeString(rules, "zeta:\n  app-name: order\n");

    try (
      ZetaWorkerContainer container = new ZetaWorkerContainer()
        .withAppName("order")
        .withGroup("payments")
        .withAuthToken("s3cr3t")
        .withRulesFile(rules)
    ) {
      assertThat(container.getEnvMap())
        .containsEntry("ZETA_APP_NAME", "order")
        .containsEntry("ZETA_GROUP", "payments")
        .containsEntry("ZETA_TRANSPORT_AUTH_TOKENS_0", "s3cr3t")
        .containsEntry("SPRING_CONFIG_ADDITIONAL_LOCATION", "optional:file:" + ZetaWorkerContainer.RULES_MOUNT_PATH);
      assertThat(container.getCopyToFileContainerPathMap().values()).containsExactly(
        ZetaWorkerContainer.RULES_MOUNT_PATH
      );
    }
  }

  @Test
  void rejectsInvalidConstructorAndFluentArguments() {
    assertThatThrownBy(() -> new ZetaWorkerContainer("  ")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ZetaWorkerContainer((DockerImageName) null)).isInstanceOf(NullPointerException.class);
    try (ZetaWorkerContainer container = new ZetaWorkerContainer()) {
      assertThatThrownBy(() -> container.withAppName(" ")).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> container.withGroup(" ")).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> container.withAuthToken(" ")).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> container.withRulesFile(null)).isInstanceOf(NullPointerException.class);
    }
  }
}
