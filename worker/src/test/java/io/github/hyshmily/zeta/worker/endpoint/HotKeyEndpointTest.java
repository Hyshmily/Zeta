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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.endpoint.KeyRedactor;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingScheduler;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The summary exposes effective runtime state only; the two elapsed fields never go negative. */
class HotKeyEndpointTest {

  private static HotKeyEndpoint newEndpoint(
    RuleResolver rules,
    HotKeyRegistry registry,
    CoolingScheduler cooling,
    SlidingWindowDetector detector,
    KeyRedactor keyRedactor
  ) {
    return new HotKeyEndpoint(rules, WindowGeometry.of(1_000, 16), registry, cooling, detector, keyRedactor);
  }

  @Test
  void durationsAreNonNegativeWhenTheEntrySnapshotIsAheadOfTheClock() {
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

    HotKeyEndpoint endpoint = newEndpoint(
      mock(RuleResolver.class),
      registry,
      mock(CoolingScheduler.class),
      detector,
      KeyRedactor.of(true)
    );

    Map<String, Object> view = endpoint.info("k");

    assertThat(view.get("promotedForMs")).isEqualTo(0L);
    assertThat(view.get("belowForMs")).isEqualTo(0L);
    assertThat(view.get("promotedVersion")).isEqualTo(7L);
    assertThat(view).containsEntry("key", "k");
  }

  /**
   * A per-key view answers with the key it was asked about. Redaction is opt-in and changes only the
   * rendering: the lookup still uses the raw key, so the window state stays correct.
   */
  @Test
  void aKeyViewRedactsTheBusinessKeyWhenRedactionIsOn() {
    HotKeyRule rule = new HotKeyRule("r", MatchType.EXACT, "k", 0, 0, 1, 0L, 0L, 60_000L, null);
    HotKeyRegistry registry = mock(HotKeyRegistry.class);
    HE entry = mock(HE.class);
    when(registry.entry("k")).thenReturn(entry);
    when(entry.rule()).thenReturn(rule);
    when(entry.promotedAt()).thenReturn(0L);
    when(entry.belowSince()).thenReturn(HE.NOT_BELOW);
    when(entry.nextCheckAt()).thenReturn(Long.MAX_VALUE);
    when(entry.version()).thenReturn(1L);

    Map<String, Object> view = newEndpoint(
      mock(RuleResolver.class),
      registry,
      mock(CoolingScheduler.class),
      mock(SlidingWindowDetector.class),
      KeyRedactor.of(false)
    ).info("k");

    assertThat(view).containsEntry("hot", true);
    assertThat((String) view.get("key")).startsWith("k#").contains("(len=1)");
  }

  /**
   * An overdue check reports the remaining time as negative: that is the "overdue by" reading the
   * operator uses while the wheel hand-off or the repair sweep is still pending, not an error.
   */
  @Test
  void anOverdueCheckReportsNegativeRemainingTime() {
    HotKeyRule rule = new HotKeyRule("r", MatchType.EXACT, "k", 0, 0, 1, 0L, 0L, 60_000L, null);
    HotKeyRegistry registry = mock(HotKeyRegistry.class);
    HE entry = mock(HE.class);
    when(registry.entry("k")).thenReturn(entry);
    when(entry.rule()).thenReturn(rule);
    when(entry.promotedAt()).thenReturn(1L);
    when(entry.belowSince()).thenReturn(0L);
    when(entry.nextCheckAt()).thenReturn(1L);
    when(entry.version()).thenReturn(1L);

    HotKeyEndpoint endpoint = newEndpoint(
      mock(RuleResolver.class),
      registry,
      mock(CoolingScheduler.class),
      mock(SlidingWindowDetector.class),
      KeyRedactor.of(true)
    );

    assertThat((Long) endpoint.info("k").get("nextCheckInMs")).isNegative();
  }

  /**
   * A saturated deadline is {@link Long#MAX_VALUE}; subtracting a negative monotonic sample would
   * wrap the remaining time negative and report a live check as long overdue.
   */
  @Test
  void aSaturatedNextCheckStaysPositiveUnderANegativeClock() {
    long base = TimeSource.monotonicMillis();
    try {
      TimeSource.setTimeOffsetForTest(0, -base - 1_000L);
      HotKeyRule rule = new HotKeyRule("r", MatchType.EXACT, "k", 0, 0, 1, 0L, 0L, 60_000L, null);
      HotKeyRegistry registry = mock(HotKeyRegistry.class);
      HE entry = mock(HE.class);
      when(registry.entry("k")).thenReturn(entry);
      when(entry.rule()).thenReturn(rule);
      when(entry.promotedAt()).thenReturn(-1_000L);
      when(entry.belowSince()).thenReturn(HE.NOT_BELOW);
      when(entry.nextCheckAt()).thenReturn(Long.MAX_VALUE);
      when(entry.version()).thenReturn(1L);

      HotKeyEndpoint endpoint = newEndpoint(
        mock(RuleResolver.class),
        registry,
        mock(CoolingScheduler.class),
        mock(SlidingWindowDetector.class),
        KeyRedactor.of(true)
      );

      assertThat(endpoint.info("k").get("nextCheckInMs")).isEqualTo(Long.MAX_VALUE);
    } finally {
      TimeSource.setTimeOffsetForTest(0, 0);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void summaryExposesOnlyEffectiveRuntimeState() {
    HotKeyRule rule = new HotKeyRule("user-prefix", MatchType.PREFIX, "user:", 0, 0, 160, 0L, 0L, 60_000L, null);
    HotKeyRule defaults = new HotKeyRule("default", MatchType.PREFIX, "default:", 0, 0, 100, 0L, 0L, 60_000L, null);
    RuleResolver rules = new RuleResolver(RuleSet.of(List.of(rule), defaults), 10, new WorkerDetectionMetrics(null));
    HotKeyRegistry registry = mock(HotKeyRegistry.class);
    when(registry.size()).thenReturn(1234);
    when(registry.rejected()).thenReturn(12L);
    CoolingScheduler cooling = mock(CoolingScheduler.class);
    when(cooling.scheduled()).thenReturn(900);
    SlidingWindowDetector detector = mock(SlidingWindowDetector.class);
    when(detector.activeWindows()).thenReturn(4321);
    when(detector.rejectedNewKeys()).thenReturn(7L);
    when(detector.capacityEvictions()).thenReturn(3L);

    HotKeyEndpoint endpoint = newEndpoint(rules, registry, cooling, detector, KeyRedactor.of(true));

    Map<String, Object> summary = endpoint.info(null);

    Map<String, Object> detection = (Map<String, Object>) summary.get("detection");
    assertThat(detection).containsOnlyKeys("window", "minHotCount", "rulesHash");
    assertThat(detection).containsEntry("window", "992ms/16");

    Map<String, Object> table = (Map<String, Object>) summary.get("detector");
    assertThat(table).containsOnlyKeys("activeWindows", "rejectedNewKeys", "capacityEvictions");
    assertThat(table).containsEntry("activeWindows", 4321);
    assertThat(table).containsEntry("rejectedNewKeys", 7L);
    assertThat(table).containsEntry("capacityEvictions", 3L);

    Map<String, Object> hot = (Map<String, Object>) summary.get("hot");
    assertThat(hot).containsOnlyKeys("active", "rejected");

    Map<String, Object> cool = (Map<String, Object>) summary.get("cooling");
    assertThat(cool).containsOnlyKeys("scheduled");

    List<Map<String, Object>> ruleViews = (List<Map<String, Object>>) summary.get("rules");
    assertThat(ruleViews).hasSize(2);
    assertThat(ruleViews.get(0)).containsOnlyKeys("id", "effectiveHotQps", "matches", "promotions", "aborts", "cools");
  }
}
