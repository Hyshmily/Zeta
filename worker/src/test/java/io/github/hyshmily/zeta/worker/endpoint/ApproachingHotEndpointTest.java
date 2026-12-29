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
import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.transport.grpc.worker.SessionRegistry;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.rule.SliceTotalWindow;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.dispatch.ingest.ReportConsumer;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.endpoint.InvalidEndpointRequestException;

/** Approaching-hot preview, tenant/rule window totals, key redaction, and parameter validation. */
@ZetaContractTest
class ApproachingHotEndpointTest {

  private static final WindowGeometry WINDOW = WindowGeometry.of(1_024L, 16);

  @Test
  @SuppressWarnings("unchecked")
  void reportsOrderedApproachingHotCandidatesWindowTotalsAndRedactsKeys(VirtualClock clock) {
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    try {
      WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(meterRegistry, "shop");
      HotKeyRule share = new HotKeyRule("sku", MatchType.PREFIX, "sku:", 0, 0, 100L, 10L, 1_000L, 100L, null, 0.5d);
      HotKeyRule surge = new HotKeyRule("vip", MatchType.EXACT, "vip:1", 0, 1, 20L, 2L, 1_000L, 100L, null, 0.0d, 3.0d);
      HotKeyRule defaults = new HotKeyRule(
        "defaults",
        MatchType.REGEX,
        ".*",
        Integer.MIN_VALUE,
        -1,
        100L,
        10L,
        1_000L,
        100L,
        null
      );
      SlidingWindowDetector detector = new SlidingWindowDetector(WINDOW, 1_000L, 0);
      RuleResolver rules = new RuleResolver(RuleSet.of(List.of(share, surge), defaults), 16, metrics, WINDOW, null);
      HotKeyRegistry registry = new HotKeyRegistry(
        16,
        metrics,
        new AtomicLong(),
        detector::windowSumAt,
        new CoolingWheels(1)
      );
      DetectionPipeline pipeline = new DetectionPipeline(detector, rules, registry, new NoopSink(), 15_000L, true);
      SliceTotalWindow tenantWindow = new SliceTotalWindow(WINDOW);
      metrics.bindTrafficWindow(() -> tenantWindow.sumAt(clock.monoMillis()));
      ReportConsumer consumer = new ReportConsumer(pipeline, 1L, metrics, "shop", tenantWindow);

      consumer.onFrame(
        WireCodec.encodeReport(
          new ReportMessage(
            1L,
            "shop",
            clock.wallMillis(),
            1L,
            new String[] { "sku:hot", "sku:cold", "sku:a", "sku:b", "vip:1", "plain:70" },
            new long[] { 150L, 40L, 80L, 80L, 10L, 70L },
            6
          )
        )
      );

      assertThat(
        meterRegistry.get(WorkerDetectionMetrics.METRIC_REPORTS_WINDOW_TOTAL).tag("app", "shop").gauge().value()
      ).isEqualTo(430.0d);
      assertThat(
        meterRegistry
          .get(WorkerDetectionMetrics.METRIC_RULE_WINDOW_TOTAL)
          .tag("app", "shop")
          .tag("rule", "sku")
          .gauge()
          .value()
      ).isEqualTo(350.0d);

      ZetaWorkerEndpoint endpoint = new ZetaWorkerEndpoint(
        Map.of(
          "shop",
          new ZetaWorkerEndpoint.TenantView(
            "shop",
            rules,
            WINDOW,
            registry,
            new CoolingWheels(1),
            detector,
            new SessionRegistry(),
            () -> tenantWindow.sumAt(clock.monoMillis()),
            null,
            token -> true,
            null,
            null,
            null,
            null
          )
        ),
        KeyRedactor.of(true),
        new WorkerIdentity("worker-0", 1L)
      );

      assertThat(endpoint.info(null, null, null)).doesNotContainKey("approachingHot");
      assertThatThrownBy(() -> endpoint.info(null, null, 0)).isInstanceOf(InvalidEndpointRequestException.class);
      assertThatThrownBy(() -> endpoint.info(null, null, 201)).isInstanceOf(InvalidEndpointRequestException.class);

      Map<String, Object> preview = endpoint.info(null, null, 3);
      assertThat((Map<String, Object>) preview.get("detector")).containsEntry("windowTotal", 430L);
      List<Map<String, Object>> ruleViews = (List<Map<String, Object>>) preview.get("rules");
      Map<String, Object> skuRule = ruleViews
        .stream()
        .filter(r -> "sku".equals(r.get("id")))
        .findFirst()
        .orElseThrow();
      Map<String, Object> vipRule = ruleViews
        .stream()
        .filter(r -> "vip".equals(r.get("id")))
        .findFirst()
        .orElseThrow();
      assertThat(skuRule).containsEntry("windowTotal", 350L).containsEntry("surgeRatio", null);
      assertThat(vipRule).containsEntry("windowTotal", null).containsEntry("surgeRatio", 3.0d);

      List<Map<String, Object>> approaching = (List<Map<String, Object>>) preview.get("approachingHot");
      assertThat(approaching).hasSize(3);
      assertThat(approaching.get(0))
        .containsEntry("key", "sku:a")
        .containsEntry("rule", "sku")
        .containsEntry("ratio", 0.8d);
      assertThat(approaching.get(1))
        .containsEntry("key", "sku:b")
        .containsEntry("rule", "sku")
        .containsEntry("ratio", 0.8d);
      assertThat(approaching.get(2))
        .containsEntry("key", "plain:70")
        .containsEntry("rule", "defaults")
        .containsEntry("ratio", 0.7d);

      // Redacted endpoint masks candidate keys.
      ZetaWorkerEndpoint redactedEndpoint = new ZetaWorkerEndpoint(
        Map.of(
          "shop",
          new ZetaWorkerEndpoint.TenantView(
            "shop",
            rules,
            WINDOW,
            registry,
            new CoolingWheels(1),
            detector,
            new SessionRegistry(),
            () -> tenantWindow.sumAt(clock.monoMillis()),
            null,
            token -> true,
            null,
            null,
            null,
            null
          )
        ),
        KeyRedactor.of(false),
        new WorkerIdentity("worker-0", 1L)
      );
      List<Map<String, Object>> redactedRows = (List<Map<String, Object>>) redactedEndpoint
        .info(null, null, 1)
        .get("approachingHot");
      assertThat((String) redactedRows.get(0).get("key"))
        .contains("#")
        .contains("(len=5)");
    } finally {
      meterRegistry.close();
    }
  }

  private static final class NoopSink implements io.github.hyshmily.zeta.worker.detection.DecisionSink {

    @Override
    public void submit(io.github.hyshmily.zeta.worker.detection.lifecycle.HE entry) {}

    @Override
    public void submit(io.github.hyshmily.zeta.heat.ZetaDecision decision) {}
  }
}
