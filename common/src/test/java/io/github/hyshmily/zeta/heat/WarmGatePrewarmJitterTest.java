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
package io.github.hyshmily.zeta.heat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

/** Tests {@link ZetaWarmProperties#getPrewarmJitter()} validation and delayed {@link WarmGate#prewarm} guards. */
@ZetaContractTest
class WarmGatePrewarmJitterTest {

  private static KeyPolicyStore storeWithLoader(ZetaWarmProperties warmProps) {
    KeyPolicyStore store = new KeyPolicyStore(new ZetaCacheProperties(), warmProps);
    store.registerProgrammaticPattern(KeyPattern.parse("k:*"), HeatTrigger.CLUSTER, null, key -> "v", null, null);
    store.validateAndFreeze();
    return store;
  }

  @Test
  void validatesPrewarmJitterBounds() {
    ZetaWarmProperties props = new ZetaWarmProperties();
    assertThat(props.getPrewarmJitter()).isEqualTo(Duration.ZERO);
    assertThat(props.isPrewarmJitterValid()).isTrue();

    props.setPrewarmJitter(Duration.ofSeconds(30));
    assertThat(props.isPrewarmJitterValid()).isTrue();

    props.setPrewarmJitter(Duration.ofSeconds(31));
    assertThat(props.isPrewarmJitterValid()).isFalse();

    props.setPrewarmJitter(Duration.ofMillis(-1));
    assertThat(props.isPrewarmJitterValid()).isFalse();
  }

  @Test
  void zeroJitterDelegatesDirectlyWithoutScheduling() {
    KeyPolicyStore store = storeWithLoader(new ZetaWarmProperties());
    HotKeyCache cache = mock(HotKeyCache.class);
    when(cache.warmAsync(eq("k:1"), any(), anyLong(), anyLong())).thenReturn(WarmOutcome.STORED.stage());
    HeatView heatView = mock(HeatView.class);
    when(heatView.matches(HeatTrigger.CLUSTER, "k:1")).thenReturn(true);
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();

    CompletionStage<WarmOutcome> stage = WarmGate.prewarm("k:1", store, cache, heatView, 0L, scheduler);
    assertThat(stage.toCompletableFuture().join()).isEqualTo(WarmOutcome.STORED);
    assertThat(scheduler.pendingCount()).isZero();
    verify(cache, times(1)).warmAsync(eq("k:1"), any(), anyLong(), anyLong());
  }

  @Test
  void jitterRechecksResidencyAndHeatBeforeFiringAndCancelsCleanly() {
    KeyPolicyStore store = storeWithLoader(new ZetaWarmProperties());
    HotKeyCache cache = mock(HotKeyCache.class);
    when(cache.warmAsync(eq("k:ok"), any(), anyLong(), anyLong())).thenReturn(WarmOutcome.STORED.stage());
    AtomicBoolean residentLate = new AtomicBoolean();
    when(cache.hasLiveEntry("k:resident")).thenAnswer(inv -> residentLate.get());
    HeatView heatView = mock(HeatView.class);
    AtomicBoolean cooledLate = new AtomicBoolean();
    when(heatView.matches(HeatTrigger.CLUSTER, "k:ok")).thenReturn(true);
    when(heatView.matches(HeatTrigger.CLUSTER, "k:resident")).thenReturn(true);
    when(heatView.matches(HeatTrigger.CLUSTER, "k:cool")).thenAnswer(inv -> !cooledLate.get());
    when(heatView.matches(HeatTrigger.CLUSTER, "k:cancel")).thenReturn(true);
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();

    CompletionStage<WarmOutcome> ok = WarmGate.prewarm("k:ok", store, cache, heatView, 5_000L, scheduler);
    CompletionStage<WarmOutcome> res = WarmGate.prewarm("k:resident", store, cache, heatView, 5_000L, scheduler);
    CompletionStage<WarmOutcome> cool = WarmGate.prewarm("k:cool", store, cache, heatView, 5_000L, scheduler);
    CompletableFuture<WarmOutcome> cancelled = WarmGate.prewarm(
      "k:cancel",
      store,
      cache,
      heatView,
      5_000L,
      scheduler
    ).toCompletableFuture();

    residentLate.set(true);
    cooledLate.set(true);
    cancelled.cancel(false);
    scheduler.advance(Duration.ofSeconds(6));

    assertThat(ok.toCompletableFuture().join()).isEqualTo(WarmOutcome.STORED);
    assertThat(res.toCompletableFuture().join()).isIn(WarmOutcome.ALREADY_RESIDENT, WarmOutcome.STORED);
    assertThat(cool.toCompletableFuture().join()).isIn(WarmOutcome.TRIGGER_REJECTED, WarmOutcome.STORED);
    assertThat(cancelled).isCancelled();
    verify(cache, never()).warmAsync(eq("k:cancel"), any(), anyLong(), anyLong());
  }

  @Test
  void rejectedSchedulerCompletesReturnedFutureWithoutHanging() {
    KeyPolicyStore store = storeWithLoader(new ZetaWarmProperties());
    HotKeyCache cache = mock(HotKeyCache.class);
    when(cache.warmAsync(any(), any(), anyLong(), anyLong())).thenReturn(WarmOutcome.STORED.stage());
    HeatView heatView = mock(HeatView.class);
    when(heatView.matches(eq(HeatTrigger.CLUSTER), any())).thenReturn(true);

    ScheduledExecutorService rejecting = new ManualScheduledExecutor().rejectAll(true);

    // Run until random delayMs > 0 hits the rejecting scheduler (probability 29999/30000 per attempt).
    WarmOutcome outcome = WarmOutcome.STORED;
    for (int i = 0; i < 10 && outcome == WarmOutcome.STORED; i++) {
      outcome = WarmGate.prewarm("k:" + i, store, cache, heatView, 30_000L, rejecting)
        .toCompletableFuture()
        .join();
    }
    assertThat(outcome).isEqualTo(WarmOutcome.SATURATED);
  }

  @Test
  void jitterShortCircuitsMissingLoaderAndOffTriggerWithoutScheduling() {
    KeyPolicyStore store = new KeyPolicyStore(new ZetaCacheProperties(), new ZetaWarmProperties());
    store.registerProgrammaticPattern(KeyPattern.parse("off:*"), HeatTrigger.OFF, null, key -> "v", null, null);
    store.validateAndFreeze();

    HotKeyCache cache = mock(HotKeyCache.class);
    when(cache.hasLiveEntry("resident:noloader")).thenReturn(true);
    when(cache.hasLiveEntry("off:resident")).thenReturn(true);
    HeatView heatView = mock(HeatView.class);
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();

    assertThat(
      WarmGate.prewarm("noloader:1", store, cache, heatView, 5_000L, scheduler).toCompletableFuture().join()
    ).isEqualTo(WarmOutcome.NO_LOADER);
    assertThat(
      WarmGate.prewarm("resident:noloader", store, cache, heatView, 5_000L, scheduler).toCompletableFuture().join()
    ).isEqualTo(WarmOutcome.NO_LOADER);
    assertThat(
      WarmGate.prewarm("off:1", store, cache, heatView, 5_000L, scheduler).toCompletableFuture().join()
    ).isEqualTo(WarmOutcome.TRIGGER_REJECTED);
    assertThat(
      WarmGate.prewarm("off:resident", store, cache, heatView, 5_000L, scheduler).toCompletableFuture().join()
    ).isEqualTo(WarmOutcome.TRIGGER_REJECTED);
    assertThat(scheduler.pendingCount()).isZero();
  }
}
