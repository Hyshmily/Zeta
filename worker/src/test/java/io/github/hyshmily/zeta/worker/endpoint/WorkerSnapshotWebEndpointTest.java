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
package io.github.hyshmily.zeta.worker.endpoint;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.worker.WorkerApplication;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** Verifies real Spring Web MVC Actuator {@code @Selector} binding for {@code GET/POST /actuator/zeta/snapshot}. */
@ZetaIntegrationTest
@SpringBootTest(
  classes = WorkerApplication.class,
  webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
  properties = {
    "zeta.worker.enabled=true",
    "zeta.app-name=web-orders",
    "zeta.transport.port=0",
    "zeta.transport.auth-tokens[0]=web-secret",
    "zeta.worker.snapshot.enabled=true",
    "zeta.worker.snapshot.export-interval=0s",
    "management.endpoints.web.exposure.include=health,zeta,prometheus",
  }
)
class WorkerSnapshotWebEndpointTest {

  @TempDir
  static Path tempDir;

  @DynamicPropertySource
  static void paths(DynamicPropertyRegistry registry) {
    registry.add("zeta.worker.epoch-file", () -> tempDir.resolve("epoch").toString());
    registry.add("zeta.worker.snapshot.dir", () -> tempDir.toString());
  }

  @Autowired
  private TestRestTemplate rest;

  @Test
  @SuppressWarnings("unchecked")
  void bindsSelectorAndJsonStringPayloadOverHttp() throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    ResponseEntity<Map> status = rest.getForEntity("/actuator/zeta/snapshot", Map.class);
    assertThat(status.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(status.getBody()).containsEntry("appName", "web-orders").containsEntry("enabled", true);

    ResponseEntity<Map> unauthorized = rest.postForEntity(
      "/actuator/zeta/snapshot",
      Map.of("action", "export", "token", "wrong"),
      Map.class
    );
    assertThat(unauthorized.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

    ResponseEntity<Map> exported = rest.postForEntity(
      "/actuator/zeta/snapshot",
      Map.of("action", "export", "token", "web-secret", "includeEntries", "true"),
      Map.class
    );
    assertThat(exported.getStatusCode()).as("body=%s", exported.getBody()).isEqualTo(HttpStatus.OK);
    assertThat(exported.getBody()).containsEntry("action", "export").containsEntry("entryCount", 0);
    assertThat((Map<String, Object>) exported.getBody().get("snapshot")).containsEntry("version", 1);

    Map<String, Object> inline = Map.of(
      "version",
      1,
      "appName",
      "web-orders",
      "workerId",
      "w-0",
      "epoch",
      1L,
      "exportedAtMs",
      1_000L,
      "windowMs",
      1_000L,
      "entries",
      List.of(Map.of("key", "p:1", "windowSum", 50L, "effectiveQps", 50L, "ruleId", "defaults", "hotDurationMs", 10L))
    );
    String importPayload = mapper.writeValueAsString(Map.of("snapshot", inline, "replay", false));
    ResponseEntity<Map> imported = rest.postForEntity(
      "/actuator/zeta/snapshot",
      Map.of("action", "import", "token", "web-secret", "payload", importPayload),
      Map.class
    );
    assertThat(imported.getStatusCode()).as("body=%s", imported.getBody()).isEqualTo(HttpStatus.OK);
    assertThat(imported.getBody()).containsEntry("persisted", true).containsEntry("entryCount", 1);
  }
}
