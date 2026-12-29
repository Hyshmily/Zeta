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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.endpoint.KeyRedactor;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.transport.grpc.worker.SessionRegistry;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleReloader;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.endpoint.InvalidEndpointRequestException;

/** Tests for {@link ZetaWorkerEndpoint} summary, per-key views, redaction, and rule reload operation. */
@ZetaContractTest
class ZetaWorkerEndpointTest {

  private static ZetaWorkerEndpoint newEndpoint(
    RuleResolver rules,
    HotKeyRegistry registry,
    CoolingWheels wheels,
    SlidingWindowDetector detector,
    KeyRedactor keyRedactor
  ) {
    return newEndpoint(rules, registry, wheels, detector, keyRedactor, null, token -> true);
  }

  private static ZetaWorkerEndpoint newEndpoint(
    RuleResolver rules,
    HotKeyRegistry registry,
    CoolingWheels wheels,
    SlidingWindowDetector detector,
    KeyRedactor keyRedactor,
    @Nullable RuleReloader reloader,
    Predicate<@Nullable String> authVerifier
  ) {
    return new ZetaWorkerEndpoint(
      rules,
      WindowGeometry.of(1_000, 16),
      registry,
      wheels,
      detector,
      keyRedactor,
      new WorkerIdentity("worker-0", 3L),
      "order",
      new SessionRegistry(),
      reloader,
      authVerifier
    );
  }

  @Test
  void rejectsBlankKeyWithInvalidEndpointRequestException() {
    ZetaWorkerEndpoint endpoint = newEndpoint(
      mock(RuleResolver.class),
      mock(HotKeyRegistry.class),
      mock(CoolingWheels.class),
      mock(SlidingWindowDetector.class),
      KeyRedactor.of(true)
    );

    assertThatThrownBy(() -> endpoint.info(null, "   ", null)).isInstanceOf(InvalidEndpointRequestException.class);
    assertThatThrownBy(() -> endpoint.info(null, "", null)).isInstanceOf(InvalidEndpointRequestException.class);
  }

  @Test
  void durationsAreNonNegativeAndSaturatedNextCheckReturnsNull() {
    HotKeyRule rule = new HotKeyRule("r", MatchType.EXACT, "k", 0, 0, 1, 0L, 0L, 60_000L, null);
    HotKeyRegistry registry = mock(HotKeyRegistry.class);
    HE entry = mock(HE.class);
    when(registry.entry("k")).thenReturn(entry);
    when(entry.rule()).thenReturn(rule);
    when(entry.promotedAt()).thenReturn(Long.MAX_VALUE);
    when(entry.belowSince()).thenReturn(Long.MAX_VALUE - 1L);
    when(entry.nextCheckAt()).thenReturn(Long.MAX_VALUE);
    when(entry.version()).thenReturn(7L);

    SlidingWindowDetector detector = mock(SlidingWindowDetector.class);
    when(detector.windowSum("k")).thenReturn(0L);

    ZetaWorkerEndpoint endpoint = newEndpoint(
      mock(RuleResolver.class),
      registry,
      mock(CoolingWheels.class),
      detector,
      KeyRedactor.of(true)
    );

    Map<String, Object> view = endpoint.info(null, "k", null);
    assertThat(view.get("promotedForMs")).isEqualTo(0L);
    assertThat(view.get("belowForMs")).isEqualTo(0L);
    assertThat(view.get("nextCheckInMs")).isNull();
    assertThat(view.get("promotedVersion")).isEqualTo(7L);
    assertThat(view).containsEntry("key", "k");
  }

  @Test
  void redactsKeyAndReportsOverdueCheckAndHandlesNegativeClock() {
    HotKeyRule rule = new HotKeyRule("r", MatchType.EXACT, "k", 0, 0, 1, 0L, 0L, 60_000L, null);
    HotKeyRegistry registry = mock(HotKeyRegistry.class);
    HE entry = mock(HE.class);
    when(registry.entry("k")).thenReturn(entry);
    when(entry.rule()).thenReturn(rule);
    when(entry.promotedAt()).thenReturn(0L);
    when(entry.belowSince()).thenReturn(HE.NOT_BELOW);
    when(entry.nextCheckAt()).thenReturn(1L);
    when(entry.version()).thenReturn(1L);

    Map<String, Object> redacted = newEndpoint(
      mock(RuleResolver.class),
      registry,
      mock(CoolingWheels.class),
      mock(SlidingWindowDetector.class),
      KeyRedactor.of(false)
    ).info(null, "k", null);
    assertThat((String) redacted.get("key"))
      .startsWith("k#")
      .contains("(len=1)");
    assertThat((Long) redacted.get("nextCheckInMs")).isNegative();

    TimeSource.freeze(1L, -1_000L);
    try {
      when(entry.nextCheckAt()).thenReturn(Long.MAX_VALUE);
      Map<String, Object> saturated = newEndpoint(
        mock(RuleResolver.class),
        registry,
        mock(CoolingWheels.class),
        mock(SlidingWindowDetector.class),
        KeyRedactor.of(true)
      ).info(null, "k", null);
      assertThat(saturated.get("nextCheckInMs")).isNull();
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void summaryExposesIdentitySessionsAndEffectiveDetectionState() {
    HotKeyRule rule = new HotKeyRule("user-prefix", MatchType.PREFIX, "user:", 0, 0, 160, 0L, 0L, 60_000L, null, 0.1d);
    HotKeyRule defaults = new HotKeyRule("default", MatchType.PREFIX, "default:", 0, 0, 100, 0L, 0L, 60_000L, null);
    WindowGeometry window = WindowGeometry.of(1_000, 16);
    RuleResolver rules = new RuleResolver(
      RuleSet.of(List.of(rule), defaults),
      10,
      new WorkerDetectionMetrics(null),
      window,
      null
    );
    HotKeyRegistry registry = mock(HotKeyRegistry.class);
    when(registry.size()).thenReturn(1234);
    when(registry.rejected()).thenReturn(12L);
    CoolingWheels wheels = mock(CoolingWheels.class);
    when(wheels.scheduledCount()).thenReturn(900);
    SlidingWindowDetector detector = mock(SlidingWindowDetector.class);
    when(detector.activeWindows()).thenReturn(4321);
    when(detector.rejectedNewKeys()).thenReturn(7L);
    when(detector.capacityEvictions()).thenReturn(3L);
    Path source = Path.of("/etc/zeta/rules.yml");
    RuleReloader reloader = mock(RuleReloader.class);
    when(reloader.sourcePath()).thenReturn(source);

    Map<String, Object> summary = newEndpoint(
      rules,
      registry,
      wheels,
      detector,
      KeyRedactor.of(true),
      reloader,
      token -> true
    ).info(null, null, null);

    assertThat((Map<String, Object>) summary.get("identity"))
      .containsEntry("nodeId", "worker-0")
      .containsEntry("epoch", 3L)
      .containsEntry("appName", "order");
    assertThat((Map<String, Object>) summary.get("sessions")).containsOnlyKeys(
      "active",
      "opened",
      "dropped",
      "buckets",
      "wildcardSessions",
      "prefixSessions"
    );
    assertThat((Map<String, Object>) summary.get("detection"))
      .containsOnlyKeys("window", "minHotCount", "rulesHash", "rulesReloads", "rulesFile", "runtimeOverride")
      .containsEntry("window", "992ms/16")
      .containsEntry("rulesReloads", 0L)
      .containsEntry("rulesFile", source.toString())
      .containsEntry("runtimeOverride", false);
    assertThat((Map<String, Object>) summary.get("shadow"))
      .containsEntry("rules", 0)
      .containsEntry("active", 0)
      .containsEntry("capacity", 0)
      .containsEntry("rejected", 0L);
    assertThat((Map<String, Object>) summary.get("detector"))
      .containsEntry("activeWindows", 4321)
      .containsEntry("rejectedNewKeys", 7L)
      .containsEntry("capacityEvictions", 3L)
      .containsEntry("windowTotal", 0L);
    assertThat((Map<String, Object>) summary.get("hot")).containsOnlyKeys("active", "rejected");
    assertThat((Map<String, Object>) summary.get("cooling")).containsOnlyKeys("scheduled");
    assertThat(summary).doesNotContainKey("approachingHot");
    List<Map<String, Object>> ruleViews = (List<Map<String, Object>>) summary.get("rules");
    assertThat(ruleViews).hasSize(2);
    assertThat(ruleViews.get(0))
      .containsEntry("hotShare", null)
      .containsEntry("surgeRatio", null)
      .containsEntry("windowTotal", null);
    assertThat(ruleViews.get(1))
      .containsEntry("hotShare", 0.1d)
      .containsEntry("surgeRatio", null)
      .containsEntry("windowTotal", 0L);
  }

  @Test
  void reloadChecksAuthConfigurationAndFailureMapping() {
    RuleReloader reloader = mock(RuleReloader.class);
    when(reloader.sourcePath()).thenReturn(Path.of("/etc/zeta/rules.yml"));
    when(reloader.reload()).thenReturn(new RuleReloader.ReloadResult(true, "abcd1234", 2, 1L));

    ZetaWorkerEndpoint secured = newEndpoint(
      mock(RuleResolver.class),
      mock(HotKeyRegistry.class),
      mock(CoolingWheels.class),
      mock(SlidingWindowDetector.class),
      KeyRedactor.of(true),
      reloader,
      "secret"::equals
    );

    assertThatThrownBy(() -> secured.reload(null, null))
      .isInstanceOf(InvalidEndpointRequestException.class)
      .hasMessageContaining("unauthorized");
    assertThatThrownBy(() -> secured.reload(null, "wrong"))
      .isInstanceOf(InvalidEndpointRequestException.class)
      .hasMessageContaining("unauthorized");
    assertThat(secured.reload(null, "secret"))
      .containsEntry("appName", "order")
      .containsEntry("reloaded", true)
      .containsEntry("rulesHash", "abcd1234")
      .containsEntry("rulesCount", 2)
      .containsEntry("reloads", 1L);

    ZetaWorkerEndpoint unconfigured = newEndpoint(
      mock(RuleResolver.class),
      mock(HotKeyRegistry.class),
      mock(CoolingWheels.class),
      mock(SlidingWindowDetector.class),
      KeyRedactor.of(true),
      null,
      token -> true
    );
    assertThatThrownBy(() -> unconfigured.reload(null, null))
      .isInstanceOf(InvalidEndpointRequestException.class)
      .hasMessageContaining("not-configured");

    when(reloader.reload()).thenThrow(new IllegalStateException("bad rule"));
    assertThatThrownBy(() -> secured.reload(null, "secret"))
      .isInstanceOf(InvalidEndpointRequestException.class)
      .hasMessageContaining("bad rule");
  }

  @Test
  @SuppressWarnings("unchecked")
  void summaryExposesGroupAndSessionSubscriptionStatsInSingleAndMultiTenantModes() {
    RuleResolver rules = mock(RuleResolver.class);
    when(rules.bindings()).thenReturn(List.of());
    HotKeyRegistry registry = mock(HotKeyRegistry.class);
    CoolingWheels wheels = mock(CoolingWheels.class);
    SlidingWindowDetector detector = mock(SlidingWindowDetector.class);
    WindowGeometry window = WindowGeometry.of(1_000, 16);
    WorkerIdentity identity = new WorkerIdentity("worker-0", 3L, "payments");

    ZetaWorkerEndpoint single = new ZetaWorkerEndpoint(
      Map.of(
        "order",
        new ZetaWorkerEndpoint.TenantView(
          "order",
          rules,
          window,
          registry,
          wheels,
          detector,
          new SessionRegistry(),
          null,
          null,
          token -> true,
          null,
          null,
          null,
          null
        )
      ),
      KeyRedactor.of(true),
      identity
    );
    Map<String, Object> singleSummary = single.info(null, null, null);
    assertThat((Map<String, Object>) singleSummary.get("identity")).containsEntry("group", "payments");
    assertThat((Map<String, Object>) singleSummary.get("sessions"))
      .containsEntry("buckets", 0)
      .containsEntry("wildcardSessions", 0)
      .containsEntry("prefixSessions", 0);

    ZetaWorkerEndpoint multi = new ZetaWorkerEndpoint(
      Map.of(
        "order",
        new ZetaWorkerEndpoint.TenantView(
          "order",
          rules,
          window,
          registry,
          wheels,
          detector,
          new SessionRegistry(),
          null,
          null,
          token -> true,
          null,
          null,
          null,
          null
        ),
        "cart",
        new ZetaWorkerEndpoint.TenantView(
          "cart",
          rules,
          window,
          registry,
          wheels,
          detector,
          new SessionRegistry(),
          null,
          null,
          token -> true,
          null,
          null,
          null,
          null
        )
      ),
      KeyRedactor.of(true),
      identity
    );
    Map<String, Object> multiSummary = multi.info(null, null, null);
    assertThat((Map<String, Object>) multiSummary.get("identity")).containsEntry("group", "payments");
    Map<String, Object> tenants = (Map<String, Object>) multiSummary.get("tenants");
    Map<String, Object> orderSummary = (Map<String, Object>) tenants.get("order");
    assertThat((Map<String, Object>) orderSummary.get("identity")).containsEntry("group", "payments");
    assertThat((Map<String, Object>) orderSummary.get("sessions"))
      .containsEntry("buckets", 0)
      .containsEntry("wildcardSessions", 0)
      .containsEntry("prefixSessions", 0);
  }
}
