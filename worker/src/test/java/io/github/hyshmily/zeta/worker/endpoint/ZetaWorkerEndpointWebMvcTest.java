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

import io.github.hyshmily.zeta.endpoint.KeyRedactor;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.transport.grpc.worker.SessionRegistry;
import io.github.hyshmily.zeta.worker.config.DetectionSettings;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleAdmin;
import io.github.hyshmily.zeta.worker.detection.rule.RuleMode;
import io.github.hyshmily.zeta.worker.detection.rule.RuleReloader;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.rule.ShadowTracker;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.actuate.autoconfigure.endpoint.EndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.web.WebEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.server.ManagementContextAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.servlet.ServletManagementContextAutoConfiguration;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.http.HttpMessageConvertersAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.DispatcherServletAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.ServletWebServerFactoryAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.WebMvcAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

/** Verifies Spring Web Actuator binding for {@code @Selector} sections and {@code Map} payloads. */
@ZetaIntegrationTest
@SpringBootTest(
  classes = ZetaWorkerEndpointWebMvcTest.EndpointWebConfig.class,
  webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
  properties = { "management.endpoints.web.exposure.include=zeta" }
)
class ZetaWorkerEndpointWebMvcTest {

  @Autowired
  private TestRestTemplate rest;

  @Test
  @SuppressWarnings("unchecked")
  void selectorReadAndWriteMapPayloadsBindEndToEndOverHttp() {
    ResponseEntity<Map> summary = rest.getForEntity("/actuator/zeta", Map.class);
    assertThat(summary.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat((Map<String, Object>) summary.getBody().get("shadow")).containsEntry("rules", 0);

    Map<String, Object> upsertBody = Map.of(
      "token",
      "web-secret",
      "action",
      "upsert",
      "payload",
      "{\"id\":\"web-shadow\",\"match\":\"web:*\",\"hot-qps\":40,\"mode\":\"SHADOW\"}"
    );
    ResponseEntity<Map> upserted = postJson("/actuator/zeta/rules", upsertBody);
    assertThat(upserted.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(upserted.getBody())
      .containsEntry("ruleId", "web-shadow")
      .containsEntry("mode", "SHADOW")
      .containsEntry("runtimeOverride", true)
      .containsEntry("persisted", false);

    ResponseEntity<Map> diff = rest.getForEntity("/actuator/zeta/shadow?ruleId=web-shadow&limit=5", Map.class);
    assertThat(diff.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(diff.getBody())
      .containsEntry("bothHotCount", 0)
      .containsEntry("shadowOnlyCount", 0)
      .containsEntry("activeOnlyCount", 0);

    ResponseEntity<Map> promoted = postJson(
      "/actuator/zeta/rules",
      Map.of("token", "web-secret", "action", "promote", "ruleId", "web-shadow")
    );
    assertThat(promoted.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(promoted.getBody()).containsEntry("mode", "ACTIVE");

    ResponseEntity<Map> reloaded = postJson("/actuator/zeta", Map.of("token", "web-secret"));
    assertThat(reloaded.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(reloaded.getBody()).containsEntry("reloaded", true);

    HttpHeaders headers = new HttpHeaders();
    headers.setContentType(MediaType.APPLICATION_JSON);
    ResponseEntity<String> badToken = rest.postForEntity(
      "/actuator/zeta/rules",
      new HttpEntity<>(Map.of("token", "wrong", "action", "discard", "ruleId", "web-shadow"), headers),
      String.class
    );
    assertThat(badToken.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
  }

  @SuppressWarnings("rawtypes")
  private ResponseEntity<Map> postJson(String path, Map<String, Object> body) {
    HttpHeaders headers = new HttpHeaders();
    headers.setContentType(MediaType.APPLICATION_JSON);
    return rest.postForEntity(path, new HttpEntity<>(body, headers), Map.class);
  }

  @Configuration(proxyBeanMethods = false)
  @ImportAutoConfiguration({
    ServletWebServerFactoryAutoConfiguration.class,
    DispatcherServletAutoConfiguration.class,
    WebMvcAutoConfiguration.class,
    JacksonAutoConfiguration.class,
    HttpMessageConvertersAutoConfiguration.class,
    EndpointAutoConfiguration.class,
    WebEndpointAutoConfiguration.class,
    ManagementContextAutoConfiguration.class,
    ServletManagementContextAutoConfiguration.class,
  })
  static class EndpointWebConfig {

    @Bean
    ZetaWorkerEndpoint zetaWorkerEndpoint() {
      WindowGeometry window = WindowGeometry.of(1_000L, 8);
      HotKeyRule defaults = new HotKeyRule(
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
        RuleMode.ACTIVE
      );
      WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(null, "orders");
      SlidingWindowDetector detector = new SlidingWindowDetector(window, 100L, 0);
      ShadowTracker shadow = new ShadowTracker(16);
      RuleResolver resolver = new RuleResolver(RuleSet.of(List.of(), defaults), 16, metrics, window, null, 0L, shadow);
      RuleAdmin admin = new RuleAdmin(resolver, (payload, order) ->
        DetectionSettings.resolveSingleRule(window, DetectionSettings.parseRuleSpec(payload), order)
      );
      RuleReloader reloader = new RuleReloader() {
        @Override
        public ReloadResult reload() {
          return new ReloadResult(true, resolver.hash(), resolver.ruleCount(), resolver.reloadCount());
        }

        @Override
        public Path sourcePath() {
          return Path.of("/etc/zeta/rules.yml");
        }
      };
      CoolingWheels wheels = new CoolingWheels(2);
      HotKeyRegistry registry = new HotKeyRegistry(16, metrics, new AtomicLong(), detector::windowSumAt, wheels);
      return new ZetaWorkerEndpoint(
        Map.of(
          "orders",
          new ZetaWorkerEndpoint.TenantView(
            "orders",
            resolver,
            window,
            registry,
            wheels,
            detector,
            new SessionRegistry(),
            null,
            reloader,
            "web-secret"::equals,
            null,
            shadow,
            admin,
            null
          )
        ),
        KeyRedactor.of(false),
        new WorkerIdentity("w0", 1L)
      );
    }
  }
}
