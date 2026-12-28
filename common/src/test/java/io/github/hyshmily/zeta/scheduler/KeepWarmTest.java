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
package io.github.hyshmily.zeta.scheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.VersionedValue;
import io.github.hyshmily.zeta.counter.TideSnapshot;
import io.github.hyshmily.zeta.heat.DecisionStamp;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Pins the keep-warm local-read gate: a cluster lease may schedule a renewal, but only a read
 * observed since that warm cycle began may spend it; local TopK membership is its own evidence.
 */
@ZetaContractTest
class KeepWarmTest {

  private static final String KEY = "users:u-1";
  private static final KeyPattern PATTERN = KeyPattern.parse("users:*");
  private static final String NODE = "worker-1";

  private VirtualClock clock;
  private Cache<String, CacheEntry> cache;
  private HotKeyCache hotKeyCache;
  private HotKeyDetector detector;
  private HeatDirectory cluster;
  private CountingRefresher refresher;
  private ScheduledExecutorService scheduler;
  private AtomicReference<Runnable> scheduled;
  private AtomicLong scheduledDelay;
  private KeepWarm keepWarm;
  private CacheEntry entry;
  private ZetaCacheProperties cacheProps;
  private ZetaWarmProperties props;

  @BeforeEach
  void setUp(VirtualClock clock) {
    this.clock = clock;
    cacheProps = new ZetaCacheProperties();
    props = new ZetaWarmProperties();

    cache = Caffeine.newBuilder().build();
    hotKeyCache = mock(HotKeyCache.class);
    detector = mock(HotKeyDetector.class);
    cluster = new HeatDirectory(1_000, 60_000L, Runnable::run, null, null);
    KeyPolicyStore policies = new KeyPolicyStore(cacheProps, props);
    policies.registerProgrammaticPattern(
      PATTERN,
      HeatTrigger.OFF,
      HeatTrigger.CLUSTER,
      null,
      null,
      new TtlDeclaration(0L, 30_000L)
    );
    policies.registerProgrammaticPattern(PATTERN, null, null, key -> "renewed", null, null);

    refresher = new CountingRefresher(cache);
    scheduler = mock(ScheduledExecutorService.class);
    scheduled = new AtomicReference<>();
    scheduledDelay = new AtomicLong();
    when(scheduler.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
      scheduled.set(invocation.getArgument(0));
      scheduledDelay.set(invocation.getArgument(1, Long.class));
      return mock(ScheduledFuture.class);
    });

    keepWarm = new KeepWarm(
      cache,
      hotKeyCache,
      new HeatView(cluster, detector, null),
      policies,
      refresher,
      scheduler,
      new MonotonicStampClock(1L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS),
      new TtlPolicy(cacheProps),
      props
    );
    entry = entry(new TtlPolicy(cacheProps), "v", 1L, 60_000L, 30_000L);
  }

  private static CacheEntry entry(TtlPolicy ttlPolicy, Object value, long version, long hardTtlMs, long softTtlMs) {
    return CacheEntry.create(
      value,
      version,
      hardTtlMs,
      ttlPolicy.hardExpireAt(hardTtlMs),
      softTtlMs,
      ttlPolicy.softExpireAt(softTtlMs)
    );
  }

  private void grantClusterLease() {
    cluster.grant(new WorkerDecision(KEY, DecisionStamp.hot(1L, NODE, 1L), 1L));
  }

  @Test
  void aSoftWindowBelowTheMinimum_shouldRenewAgainstTheHardDeadline() {
    ZetaWarmProperties configured = new ZetaWarmProperties();
    cacheProps = new ZetaCacheProperties();
    KeyPolicyStore policies = new KeyPolicyStore(cacheProps, configured);
    policies.registerProgrammaticPattern(
      PATTERN,
      HeatTrigger.OFF,
      HeatTrigger.CLUSTER,
      null,
      null,
      new TtlDeclaration(0L, 30_000L)
    );
    policies.registerProgrammaticPattern(PATTERN, null, null, key -> "renewed", null, null);
    TtlPolicy ttlPolicy = new TtlPolicy(cacheProps);
    AtomicReference<Runnable> fire = new AtomicReference<>();
    scheduler = mock(ScheduledExecutorService.class);
    when(scheduler.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
      fire.set(invocation.getArgument(0));
      return mock(ScheduledFuture.class);
    });
    KeepWarm shortSoft = new KeepWarm(
      cache,
      hotKeyCache,
      new HeatView(cluster, detector, null),
      policies,
      refresher,
      scheduler,
      new MonotonicStampClock(1L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS),
      ttlPolicy,
      configured
    );
    // A one-second soft window against a two-second floor: the soft deadline cannot hold a
    // renewal, so the long hard TTL is the deadline that must be defended.
    CacheEntry shortWindow = entry(ttlPolicy, "v", 1L, 60_000L, 1_000L);
    grantClusterLease();
    cache.put(KEY, shortWindow);

    shortSoft.scheduleIfEligible(KEY, shortWindow, WarmSignal.HEAT);
    assertThat(fire.get()).isNotNull();
    shortSoft.onReads(reads(KEY), TimeSource.monotonicMillis() + 1L);
    fire.get().run();

    assertThat(refresher.renewals).isEqualTo(1);
  }

  @Test
  void aDisabledScheduler_shouldNotProbeHeatOnTheTide() {
    props.setEnabled(false);

    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 1L);

    verifyNoInteractions(detector);
  }

  @Test
  void clusterLeaseWithoutARead_shouldNotSpendTheRenewal() {
    grantClusterLease();
    cache.put(KEY, entry);

    keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.HEAT);
    assertThat(scheduled.get()).isNotNull();
    scheduled.get().run();

    assertThat(refresher.renewals).isZero();
  }

  @Test
  void clusterLeaseAfterARead_shouldRenewOncePerWarmCycle() {
    grantClusterLease();
    cache.put(KEY, entry);
    keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.HEAT);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 1L);

    scheduled.get().run();
    assertThat(refresher.renewals).isEqualTo(1);

    // The renewal re-armed the next cycle without new read evidence: it must not fire.
    scheduled.get().run();
    assertThat(refresher.renewals).isEqualTo(1);
  }

  @Test
  void localHeatIsItsOwnEvidence() {
    useLocalKeepWarmTrigger();
    cache.put(KEY, entry);

    keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.WRITE);
    scheduled.get().run();

    assertThat(refresher.renewals).isEqualTo(1);
  }

  @Test
  void cancelIfCold_shouldKeepTheRenewalOfALocallyHotKey() {
    useLocalKeepWarmTrigger();
    cache.put(KEY, entry);
    keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.WRITE);

    keepWarm.cancelIfCold(KEY);
    scheduled.get().run();

    assertThat(refresher.renewals).isEqualTo(1);
  }

  @Test
  void cancelIfCold_shouldDropTheRenewalWhenTheTriggerNoLongerAcceptsTheKey() {
    grantClusterLease();
    cache.put(KEY, entry);
    keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.HEAT);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 1L);
    cluster.revoke(new WorkerDecision(KEY, DecisionStamp.cool(2L, NODE, 1L), 2L));

    keepWarm.cancelIfCold(KEY);
    // Heat returns, but a task the cold judgment dropped must not spend the renewal.
    cluster.grant(new WorkerDecision(KEY, DecisionStamp.hot(3L, NODE, 1L), 3L));
    scheduled.get().run();

    assertThat(refresher.renewals).isZero();
  }

  /** Rebuilds the scheduler over a pattern whose keep-warm trigger accepts local heat only. */
  private void useLocalKeepWarmTrigger() {
    ZetaWarmProperties localProps = new ZetaWarmProperties();
    localProps.setKeepWarm(HeatTrigger.LOCAL);
    KeyPolicyStore policies = new KeyPolicyStore(new ZetaCacheProperties(), localProps);
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.OFF, HeatTrigger.LOCAL, null, null, null);
    policies.registerProgrammaticPattern(PATTERN, null, null, key -> "renewed", null, null);
    when(detector.contains(KEY)).thenReturn(true);
    scheduler = mock(ScheduledExecutorService.class);
    when(scheduler.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
      scheduled.set(invocation.getArgument(0));
      return mock(ScheduledFuture.class);
    });
    keepWarm = new KeepWarm(
      cache,
      hotKeyCache,
      new HeatView(cluster, detector, null),
      policies,
      refresher,
      scheduler,
      new MonotonicStampClock(1L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS),
      new TtlPolicy(new ZetaCacheProperties()),
      localProps
    );
  }

  @Test
  void shortWindow_shouldKeepTheLeadBelowAQuarterOfTheWindow() {
    grantClusterLease();
    CacheEntry shortEntry = entry(new TtlPolicy(cacheProps), "v", 1L, 4_000L, 0L);
    cache.put(KEY, shortEntry);

    keepWarm.scheduleIfEligible(KEY, shortEntry, WarmSignal.HEAT);

    assertThat(scheduled.get()).isNotNull();
    // A 4 s window keeps the lead capped at window/4, leaving window - lead - jitter above 2 s.
    assertThat(scheduledDelay.get()).isGreaterThan(2_000L);
  }

  @Test
  void writeOnANewVersion_shouldKeepTheObservedReadEvidence() {
    grantClusterLease();
    cache.put(KEY, entry);
    keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.HEAT);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis());

    CacheEntry version2 = entry(new TtlPolicy(cacheProps), "v2", 2L, 60_000L, 30_000L);
    cache.put(KEY, version2);
    keepWarm.scheduleIfEligible(KEY, version2, WarmSignal.WRITE);
    scheduled.get().run();

    assertThat(refresher.renewals).isEqualTo(1);
  }

  /**
   * A read tide samples one instant for the whole batch. A task replaced while that walk is still
   * in flight already holds a newer read, and the batch's older sample must not push the evidence
   * back before the new cycle started — the next fire would then discard a key just served.
   */
  @Test
  void anOlderTideSample_shouldNotOverwriteANewerRead() {
    grantClusterLease();
    cache.put(KEY, entry);
    long tideSample = TimeSource.monotonicMillis() - 1_000L;
    keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.HEAT);

    // A write re-arms the cycle and a real read lands on it while the tide is still walking.
    CacheEntry version2 = entry(new TtlPolicy(cacheProps), "v2", 2L, 60_000L, 30_000L);
    cache.put(KEY, version2);
    keepWarm.scheduleIfEligible(KEY, version2, WarmSignal.WRITE);
    keepWarm.scheduleIfEligible(KEY, version2, WarmSignal.READ);

    keepWarm.onReads(reads(KEY), tideSample);
    scheduled.get().run();

    assertThat(refresher.renewals).isEqualTo(1);
  }

  @Test
  void onReads_shouldRearmATaskBoundToAnOlderVersion() {
    grantClusterLease();
    cache.put(KEY, entry);
    keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.HEAT);

    CacheEntry version2 = entry(new TtlPolicy(cacheProps), "v2", 2L, 60_000L, 30_000L);
    cache.put(KEY, version2);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis());
    scheduled.get().run();

    assertThat(refresher.renewals).isEqualTo(1);
  }

  @Test
  void aCancelledTask_shouldNotSpendTheRenewal() {
    grantClusterLease();
    cache.put(KEY, entry);
    keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.HEAT);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 1L);
    Runnable fire = scheduled.get();

    keepWarm.cancel(KEY);
    fire.run();

    assertThat(refresher.renewals).isZero();
  }

  @Test
  void scheduleIfEligible_shouldReportWhetherATaskIsArmed() {
    grantClusterLease();
    cache.put(KEY, entry);

    assertThat(keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.HEAT)).isTrue();
    // A pattern that declares no loader can never spend a renewal, so nothing is armed.
    assertThat(keepWarm.scheduleIfEligible("orders:k", entry, WarmSignal.HEAT)).isFalse();
  }

  /**
   * A local admission spends its prewarm budget on an absent key, and the store it lands is read
   * evidence: the task must be armed on completion, because a prewarm store does not offer itself
   * to the scheduler.
   */
  @Test
  void onLocalAdmitted_shouldArmTheResidentThePrewarmInstalled() {
    KeyPolicyStore policies = new KeyPolicyStore(cacheProps, props);
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, HeatTrigger.LOCAL, key -> "renewed", null, null);
    when(detector.contains(KEY)).thenReturn(true);
    CompletableFuture<WarmOutcome> prewarm = new CompletableFuture<>();
    when(hotKeyCache.warmAsync(any(String.class), any(), anyLong(), anyLong())).thenReturn(prewarm);
    KeepWarm local = new KeepWarm(
      cache,
      hotKeyCache,
      new HeatView(cluster, detector, null),
      policies,
      refresher,
      scheduler,
      new MonotonicStampClock(1L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS),
      new TtlPolicy(cacheProps),
      props
    );

    local.onLocalAdmitted(KEY);
    cache.put(KEY, entry);
    prewarm.complete(WarmOutcome.STORED);

    assertThat(local.isArmed(KEY)).isTrue();
  }

  @Test
  void onLocalAdmitted_shouldArmWhenWarmReportsAlreadyResident() {
    KeyPolicyStore policies = new KeyPolicyStore(cacheProps, props);
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, HeatTrigger.LOCAL, key -> "renewed", null, null);
    when(detector.contains(KEY)).thenReturn(true);
    CompletableFuture<WarmOutcome> prewarm = new CompletableFuture<>();
    when(hotKeyCache.warmAsync(any(String.class), any(), anyLong(), anyLong())).thenReturn(prewarm);
    KeepWarm local = new KeepWarm(
      cache,
      hotKeyCache,
      new HeatView(cluster, detector, null),
      policies,
      refresher,
      scheduler,
      new MonotonicStampClock(1L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS),
      new TtlPolicy(cacheProps),
      props
    );

    local.onLocalAdmitted(KEY);
    cache.put(KEY, entry);
    prewarm.complete(WarmOutcome.ALREADY_RESIDENT);

    assertThat(local.isArmed(KEY)).isTrue();
  }

  @Test
  void aVersionThatCannotBeRenewed_shouldDropTheOldTask() {
    grantClusterLease();
    cache.put(KEY, entry);
    keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.HEAT);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 1L);
    Runnable oldFire = scheduled.get();

    CacheEntry permanent = entry(new TtlPolicy(cacheProps), "p", 2L, Long.MAX_VALUE, 0L);
    cache.put(KEY, permanent);
    keepWarm.scheduleIfEligible(KEY, permanent, WarmSignal.WRITE);

    verify(scheduler, times(1)).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    oldFire.run();
    assertThat(refresher.renewals).isZero();
  }

  @Test
  void aRenewalThatSettlesAfterACancel_shouldNotRearm() {
    grantClusterLease();
    cache.put(KEY, entry);
    keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.HEAT);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 1L);
    refresher.manual = true;

    scheduled.get().run();
    assertThat(refresher.renewals).isEqualTo(1);

    keepWarm.cancel(KEY);
    refresher.pending.complete(new BackgroundRefresher.RenewOutcome.Applied(cache.getIfPresent(KEY)));

    verify(scheduler, times(1)).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    assertThat(refresher.renewals).isEqualTo(1);
  }

  @Test
  void aRenewalThatSettlesAfterWarmingIsDisabled_shouldNotRearm() {
    grantClusterLease();
    cache.put(KEY, entry);
    keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.HEAT);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 1L);
    refresher.manual = true;

    scheduled.get().run();
    props.setEnabled(false);
    refresher.pending.complete(new BackgroundRefresher.RenewOutcome.Applied(cache.getIfPresent(KEY)));

    verify(scheduler, times(1)).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    assertThat(keepWarm.isArmed(KEY)).isFalse();
  }

  @Test
  void aRenewalThatSettlesAfterKeyTurnsCold_shouldNotRearm() {
    grantClusterLease();
    cache.put(KEY, entry);
    keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.HEAT);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 1L);
    refresher.manual = true;

    scheduled.get().run();
    cluster.revoke(new WorkerDecision(KEY, DecisionStamp.cool(2L, NODE, 1L), 2L));
    refresher.pending.complete(new BackgroundRefresher.RenewOutcome.Applied(cache.getIfPresent(KEY)));

    verify(scheduler, times(1)).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    assertThat(keepWarm.isArmed(KEY)).isFalse();
  }

  @Test
  void aWriteAfterTheReadWindow_shouldNotCarryTheReadForward() throws Exception {
    grantClusterLease();
    CacheEntry shortSoft = entry(new TtlPolicy(cacheProps), "v", 1L, 60_000L, 2_500L);
    cache.put(KEY, shortSoft);
    keepWarm.scheduleIfEligible(KEY, shortSoft, WarmSignal.HEAT);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis());
    clock.advanceMono(Duration.ofMillis(2_600L));

    CacheEntry version2 = entry(new TtlPolicy(cacheProps), "v2", 2L, 60_000L, 2_500L);
    cache.put(KEY, version2);
    keepWarm.scheduleIfEligible(KEY, version2, WarmSignal.WRITE);
    scheduled.get().run();

    // The only read predates the new cycle by more than its renewal window: a write stream must
    // not keep it alive as if this instance were still serving the key.
    assertThat(refresher.renewals).isZero();
  }

  @Test
  void onReads_shouldReplaceExhaustedPlaceholderWhenNewerVersionLands() {
    grantClusterLease();
    cache.put(KEY, entry);
    keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.HEAT);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 1L);
    refresher.manual = true;

    scheduled.get().run();
    assertThat(refresher.renewals).isEqualTo(1);
    refresher.pending.complete(BackgroundRefresher.RenewOutcome.Failed.EMPTY);
    assertThat(keepWarm.isArmed(KEY)).isFalse();

    // Reads of the same exhausted version do not re-arm another renewal.
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 2L);
    assertThat(keepWarm.isArmed(KEY)).isFalse();

    // Once a newer live version is resident, the next read tide immediately replaces the
    // exhausted placeholder without waiting for periodic cleanUp().
    CacheEntry version2 = entry(new TtlPolicy(cacheProps), "v2", 2L, 60_000L, 30_000L);
    cache.put(KEY, version2);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 3L);

    assertThat(keepWarm.isArmed(KEY)).isTrue();
  }

  @Test
  void destroyDuringSchedule_shouldUnconditionallyCancelTheScheduledFuture() throws Exception {
    grantClusterLease();
    cache.put(KEY, entry);
    ScheduledFuture<?> scheduledFuture = mock(ScheduledFuture.class);
    ExecutorService destroyerPool = Executors.newSingleThreadExecutor();
    AtomicReference<Future<?>> destroyFuture = new AtomicReference<>();
    try (RaceGate gate = new RaceGate()) {
      when(scheduler.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
        Future<?> future = destroyerPool.submit(keepWarm::destroy);
        destroyFuture.set(future);
        gate.assertBlocked(future, Duration.ofMillis(50));
        return scheduledFuture;
      });

      assertThat(keepWarm.scheduleIfEligible(KEY, entry, WarmSignal.HEAT)).isFalse();
      Future<?> future = destroyFuture.get();
      assertThat(future).isNotNull();
      future.get(2, TimeUnit.SECONDS);
      verify(scheduledFuture).cancel(false);
      assertThat(keepWarm.isArmed(KEY)).isFalse();
    } finally {
      destroyerPool.shutdownNow();
      assertThat(destroyerPool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  /** Counts renewals and resolves with the resident entry so the next cycle can be re-armed. */
  private static final class CountingRefresher implements BackgroundRefresher {

    private final Cache<String, CacheEntry> cache;
    private final Semaphore limiter = new Semaphore(1);
    private int renewals;
    private boolean manual;
    private CompletableFuture<RenewOutcome> pending;

    private CountingRefresher(Cache<String, CacheEntry> cache) {
      this.cache = cache;
    }

    @Override
    public void triggerBackgroundRefresh(
      String cacheKey,
      Supplier<VersionedValue> reader,
      Predicate<Object> admission
    ) {}

    @Override
    public CompletableFuture<RenewOutcome> renewHard(
      String cacheKey,
      Supplier<VersionedValue> reader,
      Predicate<Object> admission
    ) {
      renewals++;
      if (manual) {
        pending = new CompletableFuture<>();
        return pending;
      }
      CacheEntry resident = cache.getIfPresent(cacheKey);
      return CompletableFuture.completedFuture(
        resident == null ? RenewOutcome.Skipped.ABSENT_OR_EXPIRED : new RenewOutcome.Applied(resident)
      );
    }

    @Override
    public void markSuperseded(String cacheKey) {}

    @Override
    public boolean isRefreshing(String cacheKey) {
      return false;
    }

    @Override
    public int availablePermits() {
      return limiter.availablePermits();
    }

    @Override
    public boolean tryAcquirePermit() {
      return limiter.tryAcquire();
    }

    @Override
    public void releasePermit() {
      limiter.release();
    }
  }

  /** A one-key tide snapshot, the counter's delivery shape. */
  private static TideSnapshot reads(String key) {
    return new TideSnapshot(new String[] { key }, new long[] { 1L }, 1, 1L, 500L);
  }
}
