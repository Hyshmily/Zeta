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
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.scheduler.WarmSignal;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.util.TimeSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Pins the bridge from a cluster HOT on a resident key to the local renewal scheduler. */
@ZetaContractTest
class HotKeyContextTest {

  private static final String KEY = "users:u-1";
  private static final KeyPattern PATTERN = KeyPattern.parse("users:*");
  private static final CacheLoader<Object> LOADER = key -> "v";

  private Cache<String, CacheEntry> table;
  private HotKeyCache cache;
  private KeyPolicyStore policies;
  private ZetaCacheProperties cacheProperties;
  private ZetaWarmProperties warmProperties;
  private HotKeyDetector detector;
  private HeatView heatView;
  private WorkerDecision decision;

  @BeforeEach
  void setUp() {
    cacheProperties = new ZetaCacheProperties();
    warmProperties = new ZetaWarmProperties();
    table = Caffeine.newBuilder().build();
    cache = mock(HotKeyCache.class);
    when(cache.table()).thenReturn(table);
    TtlPolicy livePolicy = new TtlPolicy(cacheProperties);
    when(cache.hasLiveEntry(anyString())).thenAnswer(invocation -> {
      CacheEntry entry = table.getIfPresent(invocation.<String>getArgument(0));
      return entry != null && !livePolicy.isLogicallyExpired(entry);
    });
    policies = new KeyPolicyStore(cacheProperties, warmProperties);
    detector = mock(HotKeyDetector.class);
    heatView = new HeatView(null, detector, null);
    decision = new WorkerDecision(KEY, DecisionStamp.hot(1L, "worker-1", 1L), 1L);
  }

  @Test
  void armKeepWarm_withResident_shouldArmARenewalThroughTheScheduler() {
    CacheEntry resident = resident(1L, 60_000L);
    table.put(KEY, resident);
    policies.registerProgrammaticPattern(PATTERN, null, HeatTrigger.CLUSTER, key -> "v", null, null);
    WarmScheduler scheduler = mock(WarmScheduler.class);
    when(scheduler.scheduleIfEligible(KEY, resident, WarmSignal.HEAT)).thenReturn(true);

    assertThat(context(scheduler).armKeepWarm()).isTrue();

    verify(scheduler).scheduleIfEligible(KEY, resident, WarmSignal.HEAT);
  }

  @Test
  void armKeepWarm_withoutAResident_shouldNotOfferAnythingToTheScheduler() {
    policies.registerProgrammaticPattern(PATTERN, null, HeatTrigger.CLUSTER, key -> "v", null, null);
    WarmScheduler scheduler = mock(WarmScheduler.class);

    assertThat(context(scheduler).armKeepWarm()).isFalse();

    verify(scheduler, never()).scheduleIfEligible(anyString(), any(CacheEntry.class), any(WarmSignal.class));
  }

  @Test
  void armKeepWarm_withoutAScheduler_shouldAnswerFalse() {
    table.put(KEY, resident(1L, 60_000L));

    assertThat(context(null).armKeepWarm()).isFalse();
  }

  @Test
  void prewarm_withAResident_shouldNotArmBehindTheCallersBack() {
    table.put(KEY, resident(1L, 60_000L));
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, HeatTrigger.CLUSTER, key -> "v", null, null);
    when(detector.contains(KEY)).thenReturn(true);
    WarmScheduler scheduler = mock(WarmScheduler.class);

    assertThat(context(scheduler).prewarm().toCompletableFuture().join()).isEqualTo(WarmOutcome.ALREADY_RESIDENT);

    verify(scheduler, never()).scheduleIfEligible(anyString(), any(CacheEntry.class), any(WarmSignal.class));
    verify(cache, never()).warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong());
  }

  @Test
  void prewarm_withoutAPrewarmTrigger_shouldSkipTheResidentProbe() {
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.OFF, null, key -> "v", null, null);
    WarmScheduler scheduler = mock(WarmScheduler.class);
    HotContext context = context(scheduler);

    assertThat(context.prewarm().toCompletableFuture().join()).isEqualTo(WarmOutcome.TRIGGER_REJECTED);

    verify(cache, never()).table();
    verify(scheduler, never()).scheduleIfEligible(anyString(), any(CacheEntry.class), any(WarmSignal.class));
  }

  @Test
  void prewarm_withoutAResident_shouldLoadThroughThePatternLoader() {
    when(detector.contains(KEY)).thenReturn(true);
    when(cache.warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong())).thenReturn(
      WarmOutcome.STORED.stage()
    );
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, null, key -> "v", null, null);
    WarmScheduler scheduler = mock(WarmScheduler.class);

    assertThat(context(scheduler).prewarm().toCompletableFuture().join()).isEqualTo(WarmOutcome.STORED);

    verify(cache).warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong());
    verify(scheduler, never()).scheduleIfEligible(anyString(), any(CacheEntry.class), any(WarmSignal.class));
  }

  @Test
  void prewarm_withTheWarmSwitchOff_shouldNeverQueryTheSource() {
    warmProperties.setEnabled(false);
    when(detector.contains(KEY)).thenReturn(true);
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, null, key -> "v", null, null);

    assertThat(context(mock(WarmScheduler.class)).prewarm().toCompletableFuture().join()).isEqualTo(
      WarmOutcome.DISABLED
    );

    verify(cache, never()).warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong());
  }

  @Test
  void prewarmAndArmKeepWarm_withAResident_shouldArmEvenWhenPrewarmIsOff() {
    CacheEntry resident = resident(1L, 60_000L);
    table.put(KEY, resident);
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.OFF, HeatTrigger.ANY, LOADER, null, null);
    WarmScheduler scheduler = mock(WarmScheduler.class);
    when(scheduler.scheduleIfEligible(KEY, resident, WarmSignal.HEAT)).thenReturn(true);

    assertThat(context(scheduler).prewarmAndArmKeepWarm().toCompletableFuture().join().outcome()).isEqualTo(
      WarmOutcome.ALREADY_RESIDENT
    );

    // "Do not cold-warm, but keep what is hot alive" is a supported declaration: the resident branch
    // must not be refused by the prewarm trigger.
    verify(scheduler).scheduleIfEligible(KEY, resident, WarmSignal.HEAT);
    verify(cache, never()).warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong());
  }

  @Test
  void prewarmAndArmKeepWarm_withoutAResident_shouldArmAfterAStoredLoad() {
    when(detector.contains(KEY)).thenReturn(true);
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, HeatTrigger.ANY, LOADER, null, null);
    WarmScheduler scheduler = mock(WarmScheduler.class);
    CacheEntry loaded = resident(1L, 60_000L);
    when(cache.warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong())).thenAnswer(inv -> {
      table.put(KEY, loaded);
      return WarmOutcome.STORED.stage();
    });
    when(scheduler.scheduleIfEligible(KEY, loaded, WarmSignal.HEAT)).thenReturn(true);

    HotContext.WarmArmOutcome result = context(scheduler).prewarmAndArmKeepWarm().toCompletableFuture().join();

    assertThat(result.outcome()).isEqualTo(WarmOutcome.STORED);
    assertThat(result.keepWarmArmed()).as("the combinator reports the arming, not only the load").isTrue();
    verify(scheduler).scheduleIfEligible(KEY, loaded, WarmSignal.HEAT);
  }

  @Test
  void prewarmAndArmKeepWarm_shouldNotArmWhenTheLoadIsRefused() {
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, HeatTrigger.ANY, null, null, null);
    WarmScheduler scheduler = mock(WarmScheduler.class);

    HotContext.WarmArmOutcome result = context(scheduler).prewarmAndArmKeepWarm().toCompletableFuture().join();

    assertThat(result.outcome()).isEqualTo(WarmOutcome.NO_LOADER);
    assertThat(result.keepWarmArmed()).as("a refused load arms nothing").isFalse();
    verify(scheduler, never()).scheduleIfEligible(anyString(), any(CacheEntry.class), any(WarmSignal.class));
  }

  @Test
  void prewarmAndArmKeepWarm_withAResidentAndTheSwitchOff_shouldAnswerResidentNotDisabled() {
    CacheEntry resident = resident(1L, 60_000L);
    table.put(KEY, resident);
    warmProperties.setEnabled(false);
    WarmScheduler scheduler = mock(WarmScheduler.class);

    assertThat(context(scheduler).prewarmAndArmKeepWarm().toCompletableFuture().join().outcome()).isEqualTo(
      WarmOutcome.ALREADY_RESIDENT
    );

    // The switch is the scheduler's gate, not the combinator's: the arming is offered once and the
    // scheduler answers false. The outcome describes the key, not the warm plane.
    verify(scheduler).scheduleIfEligible(eq(KEY), any(CacheEntry.class), eq(WarmSignal.HEAT));
  }

  @Test
  void prewarmWithCallerLoader_withAResident_shouldReturnAlreadyResidentWithoutLoading() {
    table.put(KEY, resident(1L, 60_000L));

    assertThat(context(mock(WarmScheduler.class)).prewarm(LOADER).toCompletableFuture().join()).isEqualTo(
      WarmOutcome.ALREADY_RESIDENT
    );

    verify(cache, never()).warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong());
  }

  @Test
  void renew_withoutAResident_shouldReturnAbsentOrExpired() {
    policies.registerProgrammaticPattern(PATTERN, null, null, key -> "v", null, null);
    WarmScheduler scheduler = mock(WarmScheduler.class);

    assertThat(context(scheduler).renew().toCompletableFuture().join()).isEqualTo(WarmOutcome.ABSENT_OR_EXPIRED);

    verify(cache, never()).renewAsync(anyString(), any(CacheLoader.class));
  }

  @Test
  void renew_withAResident_shouldReloadThroughThePatternLoader() {
    table.put(KEY, resident(1L, 60_000L));
    policies.registerProgrammaticPattern(PATTERN, null, null, key -> "v", null, null);
    when(cache.renewAsync(anyString(), any(CacheLoader.class))).thenReturn(WarmOutcome.STORED.stage());

    assertThat(context(mock(WarmScheduler.class)).renew().toCompletableFuture().join()).isEqualTo(WarmOutcome.STORED);

    verify(cache).renewAsync(eq(KEY), any(CacheLoader.class));
  }

  @Test
  void hasLiveEntry_shouldRejectAnEntryPastItsHardDeadline() {
    TtlPolicy ttlPolicy = new TtlPolicy(cacheProperties);
    table.put(KEY, CacheEntry.create("v", 1L, 60_000L, ttlPolicy.hardExpireAt(60_000L), 0L, Long.MAX_VALUE));
    HotContext context = context(mock(WarmScheduler.class));

    assertThat(context.hasLiveEntry()).isTrue();

    // A hard-expired entry is still returned as a snapshot but is no longer servable.
    table.put(KEY, CacheEntry.create("v", 2L, 60_000L, TimeSource.monotonicMillis() - 1_000L, 0L, Long.MAX_VALUE));

    assertThat(context.entry()).isNotNull();
    assertThat(context.entry().isHardExpired()).isTrue();
    assertThat(context.hasLiveEntry()).isFalse();
  }

  @Test
  void inPrefix_shouldTestTheBusinessKeyTextually() {
    HotContext context = context(mock(WarmScheduler.class));

    assertThat(context.inPrefix("users:")).isTrue();
    assertThat(context.inPrefix("orders:")).isFalse();
  }

  @Test
  void inPrefix_shouldNotInventABoundaryTheKeySchemeDidNotWrite() {
    WorkerDecision plainDecision = new WorkerDecision("plain-key", DecisionStamp.hot(1L, "worker-1", 1L), 1L);
    HotContext plain = HeatContextFactory.of(cache, heatView, policies, null, new TtlPolicy(cacheProperties)).hot(
      plainDecision,
      true,
      new HeatLease("plain-key", plainDecision.stamp(), 0L),
      null,
      false
    );

    // "plain-key" carries no separator, so only a bare textual prefix reaches it.
    assertThat(plain.inPrefix("plain")).isTrue();
    assertThat(plain.inPrefix("users:")).isFalse();
  }

  @Test
  void isHot_shouldCombineBothSources() {
    when(detector.contains(KEY)).thenReturn(true);
    assertThat(context(mock(WarmScheduler.class)).isHot()).isTrue();

    when(detector.contains(KEY)).thenReturn(false);
    HeatDirectory cluster = new HeatDirectory(1_000, 60_000L, Runnable::run, null, null);
    cluster.grant(new WorkerDecision(KEY, DecisionStamp.hot(1L, "worker-1", 1L), 1L));
    heatView = new HeatView(cluster, detector, null);
    assertThat(context(mock(WarmScheduler.class)).isHot()).isTrue();

    heatView = new HeatView(null, detector, null);
    assertThat(context(mock(WarmScheduler.class)).isHot()).isFalse();
  }

  @Test
  void isClusterHot_shouldReadTheLeaseTable() {
    HeatDirectory cluster = new HeatDirectory(1_000, 60_000L, Runnable::run, null, null);
    heatView = new HeatView(cluster, detector, null);
    HotContext context = context(mock(WarmScheduler.class));

    assertThat(context.isClusterHot()).isFalse();

    cluster.grant(new WorkerDecision(KEY, DecisionStamp.hot(1L, "worker-1", 1L), 1L));

    assertThat(context.isClusterHot()).isTrue();
    assertThat(context.isLocalHot()).isFalse();
  }

  @Test
  void cancelKeepWarmIfCold_shouldDelegateTheJudgmentToTheScheduler() {
    WarmScheduler scheduler = mock(WarmScheduler.class);

    cool(scheduler).cancelKeepWarmIfCold();

    verify(scheduler).cancelIfCold(KEY);
  }

  @Test
  void cancelKeepWarmIfCold_withoutAScheduler_shouldBeANoOp() {
    assertThatCode(() -> cool(null).cancelKeepWarmIfCold()).doesNotThrowAnyException();
  }

  @Test
  void newlyHot_shouldReportTheGrantTransition() {
    assertThat(context(true).newlyHot()).isTrue();
    assertThat(context(false).newlyHot()).isFalse();
  }

  @Test
  void key_shouldBeTheAppliedDecisionsKey() {
    HotContext context = context(mock(WarmScheduler.class));

    assertThat(context.decision()).isSameAs(decision);
    assertThat(context.key()).isEqualTo(decision.key());
    assertThat(context.key()).isEqualTo(KEY);
  }

  @Test
  void stripPrefix_shouldReturnSuffixOnMatchNullOtherwiseAndRejectInvalidPrefix() {
    HotContext context = context(mock(WarmScheduler.class));

    assertThat(context.stripPrefix("users:")).isEqualTo("u-1");
    assertThat(context.stripPrefix("orders:")).isNull();
    assertThat(context.stripPrefix("users_audit:")).isNull();
    assertThatThrownBy(() -> context.stripPrefix("   ")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> context.stripPrefix(null)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void prewarmWithCallerLoader_shouldStoreUnderTheKeyPatternTtl() {
    policies.registerProgrammaticPattern(PATTERN, null, null, null, null, new TtlDeclaration(45_000L, 5_000L));
    WarmScheduler scheduler = mock(WarmScheduler.class);
    when(cache.warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong())).thenReturn(
      WarmOutcome.STORED.stage()
    );

    assertThat(context(scheduler).prewarm(LOADER).toCompletableFuture().join()).isEqualTo(WarmOutcome.STORED);
    verify(cache).warmAsync(KEY, LOADER, 45_000L, 5_000L);
  }

  @Test
  void policy_shouldProjectThePatternThatGovernsTheKey() {
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, HeatTrigger.CLUSTER, LOADER, null, null);

    assertThat(context(mock(WarmScheduler.class)).policy().prewarm()).isEqualTo(HeatTrigger.LOCAL);
    assertThat(context(mock(WarmScheduler.class)).policy().hasLoader()).isTrue();
  }

  private CacheEntry resident(long version, long hardTtlMs) {
    TtlPolicy ttlPolicy = new TtlPolicy(cacheProperties);
    return CacheEntry.create("v", version, hardTtlMs, ttlPolicy.hardExpireAt(hardTtlMs), 0L, Long.MAX_VALUE);
  }

  private HotContext context(WarmScheduler scheduler) {
    return context(true, scheduler);
  }

  private HotContext context(boolean newlyHot) {
    return context(newlyHot, mock(WarmScheduler.class));
  }

  private HotContext context(boolean newlyHot, WarmScheduler scheduler) {
    return HeatContextFactory.of(cache, heatView, policies, scheduler, new TtlPolicy(cacheProperties)).hot(
      decision,
      newlyHot,
      new HeatLease(KEY, decision.stamp(), 0L),
      null,
      false
    );
  }

  private CoolContext cool(WarmScheduler scheduler) {
    WorkerDecision coolDecision = new WorkerDecision(KEY, DecisionStamp.cool(2L, "worker-1", 1L), 2L);
    return HeatContextFactory.of(cache, heatView, policies, scheduler, new TtlPolicy(cacheProperties)).cool(
      coolDecision,
      null,
      null,
      false
    );
  }
}
