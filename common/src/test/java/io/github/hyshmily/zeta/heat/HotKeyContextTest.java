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
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlContract;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.EntryDraft;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.model.DecisionStamp;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.scheduler.WarmSignal;
import io.github.hyshmily.zeta.sync.worker.WorkerDecision;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Pins the bridge from a cluster HOT on a resident key to the local renewal scheduler. */
class HotKeyContextTest {

  private static final String KEY = "users:u-1";
  private static final KeyPattern PATTERN = KeyPattern.parse("users:*");
  private static final CacheLoader<String, Object> LOADER = key -> "v";

  private Cache<String, CacheEntry> table;
  private HotKeyCache cache;
  private KeyPolicyRegistry policies;
  private ZetaProperties properties;
  private HotKeyDetector detector;
  private HeatView heatView;
  private WorkerDecision decision;

  @BeforeEach
  void setUp() {
    TimeSource.start();
    properties = new ZetaProperties();
    table = Caffeine.newBuilder().build();
    cache = mock(HotKeyCache.class);
    when(cache.table()).thenReturn(table);
    TtlPolicy livePolicy = new TtlPolicy(properties);
    when(cache.hasLiveEntry(anyString())).thenAnswer(invocation -> {
      CacheEntry entry = table.getIfPresent(invocation.<String>getArgument(0));
      return entry != null && !livePolicy.isLogicallyExpired(entry);
    });
    policies = new KeyPolicyRegistry(properties);
    detector = mock(HotKeyDetector.class);
    heatView = new HeatView(null, detector);
    decision = new WorkerDecision(1L, KEY, DecisionStamp.hot(1L, "worker-1", 1L));
  }

  @Test
  void armKeepWarm_withResident_shouldArmARenewalThroughTheScheduler() {
    CacheEntry resident = resident(1L, 60_000L);
    table.put(KEY, resident);
    policies.registerProgrammaticPattern(PATTERN, null, HeatTrigger.CLUSTER, key -> "v", null);
    HeatDirectory cluster = new HeatDirectory(1_000, 60_000L, Runnable::run, null, null);
    cluster.grant(new WorkerDecision(1L, KEY, DecisionStamp.hot(1L, "worker-1", 1L)));
    heatView = new HeatView(cluster, detector);
    WarmScheduler scheduler = mock(WarmScheduler.class);
    when(scheduler.scheduleIfEligible(KEY, resident, WarmSignal.HEAT)).thenReturn(true);

    assertThat(context(scheduler).armKeepWarm()).isTrue();

    verify(scheduler).scheduleIfEligible(KEY, resident, WarmSignal.HEAT);
  }

  @Test
  void armKeepWarm_withoutAResident_shouldNotOfferAnythingToTheScheduler() {
    policies.registerProgrammaticPattern(PATTERN, null, HeatTrigger.CLUSTER, key -> "v", null);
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
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, HeatTrigger.CLUSTER, key -> "v", null);
    when(detector.contains(KEY)).thenReturn(true);
    WarmScheduler scheduler = mock(WarmScheduler.class);

    assertThat(context(scheduler).prewarm().toCompletableFuture().join()).isEqualTo(WarmOutcome.ALREADY_RESIDENT);

    verify(scheduler, never()).scheduleIfEligible(anyString(), any(CacheEntry.class), any(WarmSignal.class));
    verify(cache, never()).warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong());
  }

  @Test
  void prewarm_withoutAPrewarmTrigger_shouldSkipTheResidentProbe() {
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.OFF, null, key -> "v", null);
    WarmScheduler scheduler = mock(WarmScheduler.class);
    HotKeyContext context = context(scheduler);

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
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, null, key -> "v", null);
    WarmScheduler scheduler = mock(WarmScheduler.class);

    assertThat(context(scheduler).prewarm().toCompletableFuture().join()).isEqualTo(WarmOutcome.STORED);

    verify(cache).warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong());
    verify(scheduler, never()).scheduleIfEligible(anyString(), any(CacheEntry.class), any(WarmSignal.class));
  }

  @Test
  void prewarm_withTheWarmSwitchOff_shouldNeverQueryTheSource() {
    properties.getWarm().setEnabled(false);
    when(detector.contains(KEY)).thenReturn(true);
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, null, key -> "v", null);

    assertThat(context(mock(WarmScheduler.class)).prewarm().toCompletableFuture().join()).isEqualTo(
      WarmOutcome.DISABLED
    );

    verify(cache, never()).warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong());
  }

  @Test
  void prewarmAndArmKeepWarm_withAResident_shouldArmEvenWhenPrewarmIsOff() {
    CacheEntry resident = resident(1L, 60_000L);
    table.put(KEY, resident);
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.OFF, HeatTrigger.ANY, LOADER, null);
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
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, HeatTrigger.ANY, LOADER, null);
    WarmScheduler scheduler = mock(WarmScheduler.class);
    CacheEntry loaded = resident(1L, 60_000L);
    when(cache.warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong())).thenAnswer(inv -> {
      table.put(KEY, loaded);
      return WarmOutcome.STORED.stage();
    });
    when(scheduler.scheduleIfEligible(KEY, loaded, WarmSignal.HEAT)).thenReturn(true);

    HotKeyContext.WarmArmOutcome result = context(scheduler).prewarmAndArmKeepWarm().toCompletableFuture().join();

    assertThat(result.outcome()).isEqualTo(WarmOutcome.STORED);
    assertThat(result.keepWarmArmed()).as("the combinator reports the arming, not only the load").isTrue();
    verify(scheduler).scheduleIfEligible(KEY, loaded, WarmSignal.HEAT);
  }

  @Test
  void prewarmAndArmKeepWarm_shouldNotArmWhenTheLoadIsRefused() {
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, HeatTrigger.ANY, null, null);
    WarmScheduler scheduler = mock(WarmScheduler.class);

    HotKeyContext.WarmArmOutcome result = context(scheduler).prewarmAndArmKeepWarm().toCompletableFuture().join();

    assertThat(result.outcome()).isEqualTo(WarmOutcome.NO_LOADER);
    assertThat(result.keepWarmArmed()).as("a refused load arms nothing").isFalse();
    verify(scheduler, never()).scheduleIfEligible(anyString(), any(CacheEntry.class), any(WarmSignal.class));
  }

  @Test
  void prewarmAndArmKeepWarm_withAResidentAndTheSwitchOff_shouldAnswerResidentNotDisabled() {
    CacheEntry resident = resident(1L, 60_000L);
    table.put(KEY, resident);
    properties.getWarm().setEnabled(false);
    WarmScheduler scheduler = mock(WarmScheduler.class);

    assertThat(context(scheduler).prewarmAndArmKeepWarm().toCompletableFuture().join().outcome()).isEqualTo(
      WarmOutcome.ALREADY_RESIDENT
    );

    // The switch is the scheduler's gate, not the combinator's: the arming is offered once and the
    // scheduler answers false. The outcome describes the key, not the warm plane.
    verify(scheduler).scheduleIfEligible(eq(KEY), any(CacheEntry.class), eq(WarmSignal.HEAT));
  }

  @Test
  void prewarmWithExplicitTtls_shouldRejectAnUnresolvedHardTtlBeforeLoading() {
    HotKeyContext context = context(mock(WarmScheduler.class));

    assertThatThrownBy(() -> context.prewarm(LOADER, Duration.ofMillis(0), null))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("hardTtl");
    assertThatThrownBy(() -> context.prewarm(LOADER, Duration.ofMillis(-1), null))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("hardTtl");

    verify(cache, never()).warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong());
  }

  @Test
  void prewarmWithExplicitTtls_shouldRejectANegativeSoftTtlBeforeLoading() {
    HotKeyContext context = context(mock(WarmScheduler.class));

    assertThatThrownBy(() -> context.prewarm(LOADER, Duration.ofMinutes(1), Duration.ofMillis(-1)))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("softTtl");

    verify(cache, never()).warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong());
  }

  @Test
  void prewarmWithExplicitTtls_shouldSubmitTheResolvedDurations() {
    WarmScheduler scheduler = mock(WarmScheduler.class);
    when(cache.warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong())).thenReturn(
      WarmOutcome.STORED.stage()
    );

    assertThat(context(scheduler).prewarm(LOADER, Duration.ofMinutes(1), null).toCompletableFuture().join())
      .as("null is the one spelling of no soft window")
      .isEqualTo(WarmOutcome.STORED);

    verify(cache).warmAsync(KEY, LOADER, 60_000L, 0L);
    verify(scheduler, never()).scheduleIfEligible(anyString(), any(CacheEntry.class), any(WarmSignal.class));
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
    policies.registerProgrammaticPattern(PATTERN, null, null, key -> "v", null);
    WarmScheduler scheduler = mock(WarmScheduler.class);

    assertThat(context(scheduler).renew().toCompletableFuture().join()).isEqualTo(WarmOutcome.ABSENT_OR_EXPIRED);

    verify(cache, never()).renewAsync(anyString(), any(CacheLoader.class));
  }

  @Test
  void renew_withAResident_shouldReloadThroughThePatternLoader() {
    table.put(KEY, resident(1L, 60_000L));
    policies.registerProgrammaticPattern(PATTERN, null, null, key -> "v", null);
    when(cache.renewAsync(anyString(), any(CacheLoader.class))).thenReturn(WarmOutcome.STORED.stage());

    assertThat(context(mock(WarmScheduler.class)).renew().toCompletableFuture().join()).isEqualTo(WarmOutcome.STORED);

    verify(cache).renewAsync(eq(KEY), any(CacheLoader.class));
  }

  @Test
  void hasLiveEntry_shouldRejectAnEntryPastItsHardDeadline() {
    TtlPolicy ttlPolicy = new TtlPolicy(properties);
    table.put(KEY, EntryDraft.blank(ttlPolicy).value("v").version(1L).ttl(60_000L, 0L).build());
    HotKeyContext context = context(mock(WarmScheduler.class));

    assertThat(context.hasLiveEntry()).isTrue();

    // A hard-expired entry is still returned as a snapshot but is no longer servable.
    table.put(
      KEY,
      EntryDraft.blank(ttlPolicy)
        .value("v")
        .version(2L)
        .ttl(60_000L, 0L)
        .hardExpiryAt(TimeSource.monotonicMillis() - 1_000L)
        .build()
    );

    assertThat(context.entry()).isNotNull();
    assertThat(context.entry().hardExpired()).isTrue();
    assertThat(context.hasLiveEntry()).isFalse();
  }

  @Test
  void inPrefix_shouldTestTheBusinessKeyTextually() {
    HotKeyContext context = context(mock(WarmScheduler.class));

    assertThat(context.inPrefix("users:")).isTrue();
    assertThat(context.inPrefix("orders:")).isFalse();
  }

  @Test
  void inPrefix_shouldNotInventABoundaryTheKeySchemeDidNotWrite() {
    HotKeyContext plain = HotKeyContextFactory.of(cache, heatView, policies, null, new TtlPolicy(properties)).create(
      new WorkerDecision(1L, "plain-key", DecisionStamp.hot(1L, "worker-1", 1L)),
      true,
      null,
      null,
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
    cluster.grant(new WorkerDecision(1L, KEY, DecisionStamp.hot(1L, "worker-1", 1L)));
    heatView = new HeatView(cluster, detector);
    assertThat(context(mock(WarmScheduler.class)).isHot()).isTrue();

    heatView = new HeatView(null, detector);
    assertThat(context(mock(WarmScheduler.class)).isHot()).isFalse();
  }

  @Test
  void isClusterHot_shouldReadTheLeaseTable() {
    HeatDirectory cluster = new HeatDirectory(1_000, 60_000L, Runnable::run, null, null);
    heatView = new HeatView(cluster, detector);
    HotKeyContext context = context(mock(WarmScheduler.class));

    assertThat(context.isClusterHot()).isFalse();

    cluster.grant(new WorkerDecision(1L, KEY, DecisionStamp.hot(1L, "worker-1", 1L)));

    assertThat(context.isClusterHot()).isTrue();
    assertThat(context.isLocalHot()).isFalse();
  }

  @Test
  void cancelKeepWarmIfCold_shouldDelegateTheJudgmentToTheScheduler() {
    WarmScheduler scheduler = mock(WarmScheduler.class);

    context(scheduler).cancelKeepWarmIfCold();

    verify(scheduler).cancelIfCold(KEY);
  }

  @Test
  void cancelKeepWarmIfCold_withoutAScheduler_shouldBeANoOp() {
    assertThatCode(() -> context(null).cancelKeepWarmIfCold()).doesNotThrowAnyException();
  }

  @Test
  void newlyHot_shouldReportTheGrantTransition() {
    assertThat(context(true).newlyHot()).isTrue();
    assertThat(context(false).newlyHot()).isFalse();
  }

  @Test
  void key_shouldBeTheAppliedDecisionsKey() {
    HotKeyContext context = context(mock(WarmScheduler.class));

    assertThat(context.decision()).isSameAs(decision);
    assertThat(context.key()).isEqualTo(decision.key());
    assertThat(context.key()).isEqualTo(KEY);
  }

  @Test
  void stripPrefix_shouldReturnSuffixOnMatchNullOtherwiseAndRejectInvalidPrefix() {
    HotKeyContext context = context(mock(WarmScheduler.class));

    assertThat(context.stripPrefix("users:")).isEqualTo("u-1");
    assertThat(context.stripPrefix("orders:")).isNull();
    assertThat(context.stripPrefix("users_audit:")).isNull();
    assertThatThrownBy(() -> context.stripPrefix("   ")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> context.stripPrefix(null)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void prewarmWithHardTtlOnly_shouldInheritGlobalDefaultSoftTtl() {
    properties.setSoftTtlMs(15_000L);
    WarmScheduler scheduler = mock(WarmScheduler.class);
    when(cache.warmAsync(anyString(), any(CacheLoader.class), anyLong(), anyLong())).thenReturn(
      WarmOutcome.STORED.stage()
    );
    HotKeyContext context = context(scheduler);

    assertThat(context.prewarm(LOADER, Duration.ofMinutes(1)).toCompletableFuture().join()).isEqualTo(
      WarmOutcome.STORED
    );
    assertThat(
      context
        .prewarm(() -> "v", Duration.ofMinutes(2))
        .toCompletableFuture()
        .join()
    ).isEqualTo(WarmOutcome.STORED);
    assertThat(context.prewarm(LOADER, Duration.ofMinutes(1), null).toCompletableFuture().join()).isEqualTo(
      WarmOutcome.STORED
    );

    verify(cache).warmAsync(KEY, LOADER, 60_000L, 15_000L);
    verify(cache).warmAsync(eq(KEY), any(CacheLoader.class), eq(120_000L), eq(15_000L));
    verify(cache).warmAsync(KEY, LOADER, 60_000L, 0L);
    assertThatThrownBy(() -> context.prewarm(LOADER, Duration.ZERO))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("hardTtl");
  }

  @Test
  void policy_shouldProjectThePatternThatGovernsTheKey() {
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, HeatTrigger.CLUSTER, LOADER, null);

    assertThat(context(mock(WarmScheduler.class)).policy().prewarm()).isEqualTo(HeatTrigger.LOCAL);
    assertThat(context(mock(WarmScheduler.class)).policy().hasLoader()).isTrue();
  }

  private CacheEntry resident(long version, long hardTtlMs) {
    return EntryDraft.blank(new TtlPolicy(properties)).value("v").version(version).ttl(hardTtlMs, 0L).build();
  }

  private HotKeyContext context(WarmScheduler scheduler) {
    return context(true, scheduler);
  }

  private HotKeyContext context(boolean newlyHot) {
    return context(newlyHot, mock(WarmScheduler.class));
  }

  private HotKeyContext context(boolean newlyHot, WarmScheduler scheduler) {
    return HotKeyContextFactory.of(cache, heatView, policies, scheduler, new TtlPolicy(properties)).create(
      decision,
      newlyHot,
      null,
      null,
      null,
      false
    );
  }
}
