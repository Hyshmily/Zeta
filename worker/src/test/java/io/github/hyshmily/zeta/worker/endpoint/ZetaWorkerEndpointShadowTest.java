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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.endpoint.KeyRedactor;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.transport.grpc.worker.SessionRegistry;
import io.github.hyshmily.zeta.worker.config.DetectionSettings;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleAdmin;
import io.github.hyshmily.zeta.worker.detection.rule.RuleMode;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.rule.ShadowTracker;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.endpoint.InvalidEndpointRequestException;

/** Tests for {@link ZetaWorkerEndpoint} shadow summaries, redacted diffs, and rule mutations. */
@ZetaContractTest
class ZetaWorkerEndpointShadowTest {

  private static final WindowGeometry WINDOW = WindowGeometry.of(1_000L, 8);
  private static final HotKeyRule DEFAULTS = new HotKeyRule(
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

  private static ZetaWorkerEndpoint.TenantView createView(String app, String token) {
    HotKeyRule active = new HotKeyRule(
      "prod-active",
      MatchType.PREFIX,
      "prod:",
      0,
      0,
      20L,
      2L,
      5_000L,
      1_000L,
      null,
      0.0d,
      0.0d,
      RuleMode.ACTIVE
    );
    HotKeyRule shadowRule = new HotKeyRule(
      "prod-shadow",
      MatchType.PREFIX,
      "prod:",
      0,
      1,
      10L,
      2L,
      5_000L,
      1_000L,
      null,
      0.0d,
      0.0d,
      RuleMode.SHADOW
    );
    WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(null, app);
    SlidingWindowDetector detector = new SlidingWindowDetector(WINDOW, 100L, 0);
    ShadowTracker shadow = new ShadowTracker(16);
    RuleResolver resolver = new RuleResolver(
      RuleSet.of(List.of(active, shadowRule), DEFAULTS),
      16,
      metrics,
      WINDOW,
      null,
      0L,
      shadow
    );
    RuleAdmin admin = new RuleAdmin(resolver, (payload, order) ->
      DetectionSettings.resolveSingleRule(WINDOW, DetectionSettings.parseRuleSpec(payload), order)
    );
    HotKeyRegistry registry = new HotKeyRegistry(
      16,
      metrics,
      new AtomicLong(),
      detector::windowSumAt,
      new CoolingWheels(2)
    );
    return new ZetaWorkerEndpoint.TenantView(
      app,
      resolver,
      WINDOW,
      registry,
      new CoolingWheels(2),
      detector,
      new SessionRegistry(),
      null,
      null,
      token::equals,
      null,
      shadow,
      admin,
      null
    );
  }

  @Test
  @SuppressWarnings("unchecked")
  void summaryKeyAndShadowDiffExposeRedactedCountsAndEnforceBounds() {
    ZetaWorkerEndpoint.TenantView view = createView("orders", "secret");
    view.registry().promote("prod:both", view.rules().binding("prod-active"));
    view.registry().promote("prod:active-only", view.rules().binding("prod-active"));
    view.shadow().promote("prod:both", view.rules().binding("prod-shadow"), view.rules().current());
    view.shadow().promote("prod:shadow-only", view.rules().binding("prod-shadow"), view.rules().current());

    ZetaWorkerEndpoint endpoint = new ZetaWorkerEndpoint(
      Map.of("orders", view),
      KeyRedactor.of(false),
      new WorkerIdentity("w0", 1L)
    );

    Map<String, Object> summary = endpoint.info(null, null, null);
    assertThat((Map<String, Object>) summary.get("detection")).containsEntry("runtimeOverride", false);
    assertThat((Map<String, Object>) summary.get("shadow"))
      .containsEntry("rules", 1)
      .containsEntry("active", 2)
      .containsEntry("capacity", 16)
      .containsEntry("rejected", 0L);

    Map<String, Object> keyView = endpoint.info(null, "prod:shadow-only", null);
    assertThat(keyView)
      .containsEntry("hot", false)
      .containsEntry("rule", "prod-active")
      .containsEntry("shadowHot", true)
      .containsEntry("shadowRule", "prod-shadow");

    Map<String, Object> diff = endpoint.readSection("shadow", null, "prod-shadow", 5);
    assertThat(diff)
      .containsEntry("bothHotCount", 1)
      .containsEntry("shadowOnlyCount", 1)
      .containsEntry("activeOnlyCount", 1);
    List<String> shadowOnly = (List<String>) diff.get("shadowOnlySample");
    List<String> activeOnly = (List<String>) diff.get("activeOnlySample");
    assertThat(shadowOnly).hasSize(1);
    assertThat(shadowOnly.get(0)).startsWith("k#").doesNotContain("prod:shadow-only");
    assertThat(activeOnly).hasSize(1);
    assertThat(activeOnly.get(0)).startsWith("k#").doesNotContain("prod:active-only");

    assertThatThrownBy(() -> endpoint.readSection("unknown", null, null, null)).isInstanceOf(
      InvalidEndpointRequestException.class
    );
    assertThatThrownBy(() -> endpoint.readSection("shadow", null, "prod-active", null)).isInstanceOf(
      InvalidEndpointRequestException.class
    );
    assertThatThrownBy(() -> endpoint.readSection("shadow", null, null, 0)).isInstanceOf(
      InvalidEndpointRequestException.class
    );
    assertThatThrownBy(() -> endpoint.readSection("shadow", null, null, 201)).isInstanceOf(
      InvalidEndpointRequestException.class
    );
  }

  @Test
  void operateValidatesAuthSectionActionAndPayload() {
    ZetaWorkerEndpoint.TenantView orders = createView("orders", "tok-orders");
    ZetaWorkerEndpoint.TenantView catalog = createView("catalog", "tok-catalog");
    ZetaWorkerEndpoint multi = new ZetaWorkerEndpoint(
      Map.of("orders", orders, "catalog", catalog),
      KeyRedactor.of(true),
      new WorkerIdentity("w0", 1L)
    );

    assertThatThrownBy(() -> multi.readSection("shadow", null, null, null))
      .isInstanceOf(InvalidEndpointRequestException.class)
      .hasMessageContaining("app");
    assertThatThrownBy(() -> multi.operate("rules", "orders", "wrong", "upsert", null, null, null, "{}"))
      .isInstanceOf(InvalidEndpointRequestException.class)
      .hasMessageContaining("unauthorized");
    assertThatThrownBy(() -> multi.operate("other", "orders", "tok-orders", "upsert", null, null, null, "{}"))
      .isInstanceOf(InvalidEndpointRequestException.class)
      .hasMessageContaining("unknown section");
    assertThatThrownBy(() -> multi.operate("rules", "orders", "tok-orders", "bad", null, null, null, "{}"))
      .isInstanceOf(InvalidEndpointRequestException.class)
      .hasMessageContaining("unknown action");
    assertThatThrownBy(() -> multi.operate("rules", "orders", "tok-orders", "upsert", null, null, null, "not-json"))
      .isInstanceOf(InvalidEndpointRequestException.class)
      .hasMessageContaining("invalid JSON payload");

    Map<String, Object> upserted = multi.operate(
      "rules",
      "orders",
      "tok-orders",
      "upsert",
      null,
      null,
      null,
      "{\"id\":\"checkout-s\",\"match\":\"checkout:*\",\"hot-qps\":25,\"mode\":\"SHADOW\"}"
    );
    assertThat(upserted)
      .containsEntry("appName", "orders")
      .containsEntry("changed", true)
      .containsEntry("ruleId", "checkout-s")
      .containsEntry("mode", "SHADOW")
      .containsEntry("runtimeOverride", true)
      .containsEntry("persisted", false);
    assertThat(catalog.rules().binding("checkout-s")).isNull();

    Map<String, Object> promoted = multi.operate(
      "rules",
      "orders",
      "tok-orders",
      "promote",
      "prod-shadow",
      true,
      null,
      null
    );
    assertThat(promoted).containsEntry("mode", "ACTIVE").containsEntry("replacedActiveRuleIds", List.of("prod-active"));

    Map<String, Object> discarded = multi.operate(
      "rules",
      "orders",
      "tok-orders",
      "discard",
      "checkout-s",
      null,
      null,
      null
    );
    assertThat(discarded).containsEntry("changed", true).containsEntry("ruleId", "checkout-s");
  }
}
