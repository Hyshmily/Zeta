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
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Edge-case tests for {@link KeepWarm} backoff retries, cleanup, soft rewrites, and moved deadlines. */
@ZetaContractTest
class KeepWarmEdgeTest {

  private static final String KEY = "users:edge-1";
  private static final KeyPattern PATTERN = KeyPattern.parse("users:*");

  private VirtualClock clock;
  private Cache<String, CacheEntry> cache;
  private HeatDirectory cluster;
  private TtlPolicy ttlPolicy;
  private AtomicReference<Runnable> scheduledTask;
  private ScriptedRefresher refresher;
  private KeepWarm keepWarm;

  @BeforeEach
  void setUp(VirtualClock clock) {
    this.clock = clock;
    ZetaCacheProperties cacheProps = new ZetaCacheProperties();
    ZetaWarmProperties warmProps = new ZetaWarmProperties();
    cache = Caffeine.newBuilder().build();
    cluster = new HeatDirectory(1_000, 60_000L, Runnable::run, null, null);
    ttlPolicy = new TtlPolicy(cacheProps);
    KeyPolicyStore policies = new KeyPolicyStore(cacheProps, warmProps);
    policies.registerProgrammaticPattern(
      PATTERN,
      HeatTrigger.OFF,
      HeatTrigger.CLUSTER,
      null,
      null,
      new TtlDeclaration(0L, 30_000L)
    );
    policies.registerProgrammaticPattern(PATTERN, null, null, key -> "renewed", null, null);

    scheduledTask = new AtomicReference<>();
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    when(scheduler.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
      scheduledTask.set(invocation.getArgument(0));
      return mock(ScheduledFuture.class);
    });
    refresher = new ScriptedRefresher();
    keepWarm = new KeepWarm(
      cache,
      mock(HotKeyCache.class),
      new HeatView(cluster, mock(HotKeyDetector.class), null),
      policies,
      refresher,
      scheduler,
      new MonotonicStampClock(1L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS),
      ttlPolicy,
      warmProps
    );
    cluster.grant(new WorkerDecision(KEY, DecisionStamp.hot(1L, "worker-1", 1L), 1L));
  }

  private CacheEntry entry(Object value, long version, long hardMs, long softMs) {
    return CacheEntry.create(
      value,
      version,
      hardMs,
      ttlPolicy.hardExpireAt(hardMs),
      softMs,
      ttlPolicy.softExpireAt(softMs)
    );
  }

  private static TideSnapshot reads(String key) {
    return new TideSnapshot(new String[] { key }, new long[] { 1L }, 1, 1L, 500L);
  }

  @Test
  void retriesRefusedRenewalUntilBudgetExhaustedAndReclaimsPlaceholderOnCleanup() {
    CacheEntry live = entry("v1", 1L, 60_000L, 30_000L);
    cache.put(KEY, live);
    assertThat(keepWarm.armedCount()).isZero();
    assertThat(keepWarm.scheduleIfEligible(KEY, live, WarmSignal.HEAT)).isTrue();
    assertThat(keepWarm.armedCount()).isEqualTo(1);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 1L);

    refresher.next = CompletableFuture.completedFuture(BackgroundRefresher.RenewOutcome.Skipped.LIMITER);
    for (int attempt = 0; attempt < 5; attempt++) {
      scheduledTask.get().run();
    }
    // Four retries plus the initial refusal exhaust the cycle into an unarmed placeholder.
    assertThat(refresher.calls.get()).isEqualTo(5);
    assertThat(keepWarm.isArmed(KEY)).isFalse();
    assertThat(keepWarm.armedCount()).isZero();

    // Resident is still live and same version, so cleanUp keeps the exhausted placeholder.
    keepWarm.cleanUp();
    assertThat(keepWarm.scheduleIfEligible(KEY, live, WarmSignal.READ)).isFalse();

    // Once the resident disappears, cleanUp reclaims the placeholder so a new resident can arm.
    cache.invalidate(KEY);
    keepWarm.cleanUp();
    CacheEntry restored = entry("v2", 2L, 60_000L, 30_000L);
    cache.put(KEY, restored);
    assertThat(keepWarm.scheduleIfEligible(KEY, restored, WarmSignal.WRITE)).isTrue();
    assertThat(keepWarm.armedCount()).isEqualTo(1);
  }

  @Test
  void cleanUpReclaimsExhaustedPlaceholderWhenHardDeadlinePasses() {
    CacheEntry live = entry("v1", 1L, 10_000L, 0L);
    cache.put(KEY, live);
    keepWarm.scheduleIfEligible(KEY, live, WarmSignal.HEAT);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 1L);
    refresher.next = CompletableFuture.completedFuture(
      new BackgroundRefresher.RenewOutcome.Failed(new RuntimeException())
    );
    scheduledTask.get().run();
    assertThat(keepWarm.isArmed(KEY)).isFalse();

    clock.advanceMono(Duration.ofSeconds(11));
    keepWarm.cleanUp();

    CacheEntry fresh = entry("v1", 1L, 60_000L, 0L);
    cache.put(KEY, fresh);
    assertThat(keepWarm.scheduleIfEligible(KEY, fresh, WarmSignal.READ)).isTrue();
  }

  @Test
  void fireRearmsWhenResidentHardDeadlineMovedAndObserveReadRetiresGoneOrColdTask() {
    CacheEntry v1 = entry("v1", 1L, 60_000L, 30_000L);
    cache.put(KEY, v1);
    keepWarm.scheduleIfEligible(KEY, v1, WarmSignal.HEAT);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 1L);
    Runnable firstFire = scheduledTask.get();

    // Newer version with a moved hard deadline causes fire() to re-arm instead of spending a renewal.
    CacheEntry moved = entry("v2", 2L, 90_000L, 45_000L);
    cache.put(KEY, moved);
    firstFire.run();
    assertThat(refresher.calls.get()).isZero();
    assertThat(keepWarm.isArmed(KEY)).isTrue();

    // Soft-only rewrite with same hard boundary keeps the current task without re-scheduling.
    CacheEntry softRewrite = CacheEntry.create(
      "v2-soft",
      3L,
      moved.getHardTtlMs(),
      moved.getHardExpireAtMs(),
      45_000L,
      moved.getSoftExpireAtMs() + 5_000L
    );
    cache.put(KEY, softRewrite);
    Runnable secondFire = scheduledTask.get();
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 2L);
    assertThat(scheduledTask.get()).isSameAs(secondFire);

    // Cold key with a newer version retires the observed task immediately.
    cluster.revoke(new WorkerDecision(KEY, DecisionStamp.cool(2L, "worker-1", 1L), 2L));
    cache.put(KEY, entry("v3", 4L, 90_000L, 45_000L));
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 3L);
    assertThat(keepWarm.isArmed(KEY)).isFalse();

    // Re-arming then removing the resident causes onReads to retire the orphaned task.
    cluster.grant(new WorkerDecision(KEY, DecisionStamp.hot(3L, "worker-1", 1L), 3L));
    cache.put(KEY, entry("v4", 5L, 60_000L, 30_000L));
    assertThat(keepWarm.scheduleIfEligible(KEY, cache.getIfPresent(KEY), WarmSignal.HEAT)).isTrue();
    cache.invalidate(KEY);
    keepWarm.onReads(reads(KEY), TimeSource.monotonicMillis() + 4L);
    assertThat(keepWarm.isArmed(KEY)).isFalse();
  }

  private static final class ScriptedRefresher implements BackgroundRefresher {

    private final AtomicInteger calls = new AtomicInteger();
    private CompletableFuture<RenewOutcome> next = CompletableFuture.completedFuture(RenewOutcome.Skipped.LIMITER);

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
      calls.incrementAndGet();
      return next;
    }

    @Override
    public void markSuperseded(String cacheKey) {}

    @Override
    public boolean isRefreshing(String cacheKey) {
      return false;
    }

    @Override
    public int availablePermits() {
      return 1;
    }

    @Override
    public boolean tryAcquirePermit() {
      return true;
    }

    @Override
    public void releasePermit() {}
  }
}
