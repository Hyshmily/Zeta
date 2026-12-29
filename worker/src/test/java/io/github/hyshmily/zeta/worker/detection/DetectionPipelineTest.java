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
package io.github.hyshmily.zeta.worker.detection;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The sweep's relief handoff and the already-hot report fast path. */
@ZetaUnitTest
class DetectionPipelineTest {

  private SlidingWindowDetector detector;
  private RuleResolver.View view;
  private RuleResolver rules;
  private HotKeyRegistry registry;
  private DecisionDispatcher dispatcher;

  @BeforeEach
  void setUp() {
    detector = mock(SlidingWindowDetector.class);
    view = mock(RuleResolver.View.class);
    when(view.isStaticActiveOnly()).thenReturn(true);
    rules = mock(RuleResolver.class);
    when(rules.current()).thenReturn(view);
    registry = mock(HotKeyRegistry.class);
    dispatcher = mock(DecisionDispatcher.class);
  }

  private DetectionPipeline pipeline(long retentionMs) {
    return new DetectionPipeline(detector, rules, registry, dispatcher, retentionMs, true);
  }

  @Test
  void sweepUsesTheWindowAlignedIdleBoundaryWhenReliefWasRequested() {
    when(detector.consumeReliefRequest()).thenReturn(true);

    pipeline(120_000L).sweep();

    verify(detector).evictIdle();
    verify(detector, never()).evictStale(anyLong());
  }

  @Test
  void sweepUsesTheRetentionThresholdForAnOrdinaryScan() {
    when(detector.consumeReliefRequest()).thenReturn(false);

    pipeline(120_000L).sweep();

    verify(detector).evictStale(120_000L);
  }

  @Test
  void anAlreadyHotReportRecordsTheCountWithoutComputingTheWindowSum() {
    when(registry.isHot("hot")).thenReturn(true);
    long batchSlice = 7L;

    pipeline(120_000L).onReport("hot", 5L, batchSlice);

    verify(detector).recordCountAtSlice("hot", 5L, batchSlice);
    verify(detector, never()).addCountAtSlice(anyString(), anyLong(), anyLong(), anyBoolean());
  }

  @Test
  void anExactRuleBypassesTheAdmissionGate() {
    RuleBinding exact = mock(RuleBinding.class);
    when(view.exactRule("vip")).thenReturn(exact);
    when(detector.addCountAtSlice("vip", 2L, 7L, true)).thenReturn(2L);

    pipeline(120_000L).onReport("vip", 2L, 7L);

    verify(detector).addCountAtSlice("vip", 2L, 7L, true);
    verify(view).resolveIfEligible("vip", 2L, exact);
  }

  @Test
  void anAcceptedPromotionIsHandedToTheDispatcher() {
    ZetaDecision decision = ZetaDecision.hot("k", 42L);
    HE entry = stubPromotion(decision);

    pipeline(120_000L).onReport("k", 2L, 7L);

    verify(dispatcher).submit(entry);
  }

  @Test
  void aRefusedPromotionIsNeverHandedToTheDispatcher() {
    when(detector.addCountAtSlice("k", 2L, 7L, false)).thenReturn(9L);
    RuleBinding binding = mock(RuleBinding.class);
    when(view.resolveIfEligible("k", 9L, null)).thenReturn(binding);
    when(registry.promote("k", binding)).thenReturn(null);

    pipeline(120_000L).onReport("k", 2L, 7L);

    verify(dispatcher, never()).submit(any(HE.class));
  }

  @Test
  void unsubscribedKeyStillUpdatesWindowWithoutPromotingOrDispatching() {
    when(detector.addCountAtSlice("unsub:1", 5L, 7L, false)).thenReturn(9L);
    RuleBinding binding = mock(RuleBinding.class);
    when(view.resolveIfEligible("unsub:1", 9L, null)).thenReturn(binding);
    DetectionPipeline gated = new DetectionPipeline(
      detector,
      rules,
      registry,
      dispatcher,
      null,
      key -> key.startsWith("orders:"),
      120_000L,
      true
    );

    gated.onReport("unsub:1", 5L, 7L);

    verify(detector).addCountAtSlice("unsub:1", 5L, 7L, false);
    verify(registry, never()).promote(anyString(), any());
    verify(dispatcher, never()).submit(any(HE.class));
  }

  private HE stubPromotion(ZetaDecision decision) {
    when(detector.addCountAtSlice("k", 2L, 7L, false)).thenReturn(9L);
    RuleBinding binding = mock(RuleBinding.class);
    when(view.resolveIfEligible("k", 9L, null)).thenReturn(binding);
    HE entry = mock(HE.class);
    when(entry.version()).thenReturn(decision.decisionVersion());
    when(registry.promote("k", binding)).thenReturn(entry);
    return entry;
  }
}
