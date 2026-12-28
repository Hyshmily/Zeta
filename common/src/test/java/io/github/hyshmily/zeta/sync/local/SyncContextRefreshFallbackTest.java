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
package io.github.hyshmily.zeta.sync.local;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.sync.SyncEvent;
import io.github.hyshmily.zeta.sync.SyncListener;
import io.github.hyshmily.zeta.sync.SyncListener.DegradeEffect;
import io.github.hyshmily.zeta.sync.SyncListener.DegradeReason;
import io.github.hyshmily.zeta.sync.SyncListener.SkipReason;
import io.github.hyshmily.zeta.sync.SyncPolicy;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Pins degradation reasons, tombstone handling, covered-invalidation folding, breaker denial, and
 * reload timeout isolation.
 */
@ZetaContractTest
class SyncContextRefreshFallbackTest {

  private static final KeyPattern PATTERN = KeyPattern.parse("users:*");
  private static final String KEY = "users:u-1";

  private VirtualClock clock;
  private ZetaFixture fixture;
  private ZetaCacheProperties properties;
  private ZetaWarmProperties warmProperties;
  private EntryLifecycle lifecycle;
  private KeyPolicyStore policies;
  private List<SkipReason> skips;
  private List<DegradeReason> degraded;

  @BeforeEach
  void setUp(VirtualClock clock) {
    this.clock = clock;
    fixture = ZetaFixture.builder()
      .clock(clock)
      .freezePolicies(false)
      .cacheProperties(props -> this.properties = props)
      .warmProperties(props -> this.warmProperties = props)
      .detectorProperties(props -> props.setMinCount(1))
      .build();
    lifecycle = new EntryLifecycle(fixture.rawCache(), properties);
    policies = fixture.policyStore();
    skips = new ArrayList<>();
    degraded = new ArrayList<>();
  }

  @AfterEach
  void tearDown() {
    fixture.close();
  }

  @Test
  void failingRefreshLoaderReportsFailed() {
    resident("old");
    policies.registerProgrammaticPattern(
      PATTERN,
      null,
      null,
      key -> {
        throw new IllegalStateException("source down");
      },
      null,
      null
    );

    context(Runnable::run).apply(refresh(2L), new SyncPolicy() {});

    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
    assertThat(degraded).containsExactly(DegradeReason.FAILED);
  }

  @Test
  void refreshLoaderMissReportsEmpty() {
    resident("old");
    policies.registerProgrammaticPattern(PATTERN, null, null, key -> null, null, null);

    context(Runnable::run).apply(refresh(2L), new SyncPolicy() {});

    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
    assertThat(degraded).containsExactly(DegradeReason.EMPTY);
  }

  @Test
  void refreshIsCacheableFailureReportsDeclined() {
    resident("old");
    CacheLoader<Object> loader = new CacheLoader<>() {
      @Override
      public Object load(String key) {
        return "fresh";
      }

      @Override
      public boolean isCacheable(String key, Object value) {
        throw new IllegalStateException("predicate down");
      }
    };
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null, null);

    context(Runnable::run).apply(refresh(2L), new SyncPolicy() {});

    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
    assertThat(degraded).containsExactly(DegradeReason.DECLINED);
  }

  @Test
  void refreshWithNoDeclaredLoaderReportsNoLoader() {
    resident("old");

    context(Runnable::run).apply(refresh(2L), new SyncPolicy() {});

    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
    assertThat(degraded).containsExactly(DegradeReason.NO_LOADER);
  }

  @Test
  void rejectedRefreshExecutorDegradesToVersionedInvalidation() {
    markLocalHot(KEY);
    CountingLoader loader = new CountingLoader("fresh");
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, null, loader, null, null);
    Executor rejecting = command -> {
      throw new RejectedExecutionException("saturated");
    };

    context(rejecting).apply(refresh(1L), new SyncPolicy() {});

    assertThat(loader.loads).hasValue(0);
    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
    assertThat(degraded).containsExactly(DegradeReason.SATURATED);
  }

  @Test
  void warmSchedulerFailureAfterPeerWriteDoesNotDegradeAppliedValue() {
    resident("old");
    policies.registerProgrammaticPattern(PATTERN, null, null, new CountingLoader("new"), null, null);
    WarmScheduler scheduler = mock(WarmScheduler.class);
    doThrow(new IllegalStateException("scheduler down"))
      .when(scheduler)
      .scheduleIfEligible(anyString(), any(CacheEntry.class), any());

    context(Runnable::run, defaultReloader(), scheduler, null).apply(refresh(2L), new SyncPolicy() {});

    assertThat(fixture.rawCache().getIfPresent(KEY).value()).isEqualTo("new");
    assertThat(skips).isEmpty();
  }

  @Test
  void coveredInvalidateAbsorbedWhileRefreshSettlesStillHardRemovesResident() {
    hotResident("old");
    List<Runnable> queued = new ArrayList<>();
    SyncContext[] holder = new SyncContext[1];
    CacheLoader<Object> loader = new CacheLoader<>() {
      @Override
      public Object load(String key) {
        return null;
      }

      @Override
      public Object reload(String key) {
        holder[0].apply(refresh(10L, 9L), new SyncPolicy() {});
        return null;
      }
    };
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null, null);
    SyncContext context = context(queued::add);
    holder[0] = context;

    context.apply(refresh(10L), new SyncPolicy() {});
    assertThat(queued).hasSize(1);
    queued.get(0).run();

    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
  }

  @Test
  void tombstoneRefusedValueStillAppliesCoveredInvalidate() {
    hotResident("old");
    CacheEntry clipped = fixture
      .rawCache()
      .getIfPresent(KEY)
      .withSoftExpireAt(clock.monoMillis() - 1L);
    fixture.rawCache().put(KEY, clipped);
    lifecycle.recordInvalidation(KEY, 12L);

    context(Runnable::run).apply(refresh(11L, 10L), new SyncPolicy() {});

    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
    assertThat(skips).containsExactly(SkipReason.SUPERSEDED, SkipReason.INVALIDATION_TOMBSTONE);
  }

  @Test
  void coveredRemovalInBatchFoldsIntoStrictlyNewerInFlightRefreshWithoutEvicting() {
    resident("old");
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.OFF, null, new CountingLoader("fresh"), null, null);
    List<Runnable> queued = new ArrayList<>();
    SyncContext context = context(queued::add);

    context.apply(refresh(20L), new SyncPolicy() {});
    assertThat(queued).hasSize(1);

    context.apply(refresh(5L, 10L), new SyncPolicy() {});
    assertThat(fixture.rawCache().getIfPresent(KEY)).isNotNull();
    assertThat(skips).contains(SkipReason.SUPERSEDED);

    queued.get(0).run();
    assertThat(fixture.rawCache().getIfPresent(KEY).value()).isEqualTo("fresh");
    assertThat(fixture.rawCache().getIfPresent(KEY).dataVersion()).isEqualTo(20L);
  }

  @Test
  void valueOlderThanCoveredRemovalNeverRunsLoader() {
    resident("old");
    CountingLoader loader = new CountingLoader("new");
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null, null);

    context(Runnable::run).apply(refresh(2L, 5L), new SyncPolicy() {});

    assertThat(loader.reloads).hasValue(0);
    assertThat(loader.loads).hasValue(0);
    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
    assertThat(skips).contains(SkipReason.SUPERSEDED);
  }

  @Test
  void evictionAndLateInvalidateUnderTombstoneSkipWithoutDisturbingFlightOrScheduler() {
    lifecycle.recordInvalidation(KEY, 100L);
    SingleFlight singleFlight = mock(SingleFlight.class);
    WarmScheduler scheduler = mock(WarmScheduler.class);
    SyncContext context = context(Runnable::run, defaultReloader(), scheduler, singleFlight);

    context.fallbackEvict(new SyncEvent(KEY, SyncType.INVALIDATE, 90L, 0L));
    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
    verifyNoInteractions(singleFlight, scheduler);

    context.apply(invalidate(90L), new SyncPolicy() {});
    assertThat(skips).containsExactly(SkipReason.INVALIDATION_TOMBSTONE);
  }

  @Test
  void refreshSuppressedByBreakerDoesNotCallLoader() {
    resident("old");
    CountingLoader loader = new CountingLoader("fresh");
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null, null);

    context(Runnable::run, openBreakerReloader(), null, null).apply(refresh(2L), new SyncPolicy() {});

    assertThat(loader.reloads).hasValue(0);
    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
    assertThat(degraded).containsExactly(DegradeReason.BREAKER_OPEN);
  }

  @Test
  void refreshThatOutlivesBudgetReportsTimeoutAndDegrades() throws InterruptedException {
    resident("old");
    CountDownLatch release = new CountDownLatch(1);
    CacheLoader<Object> loader = new CacheLoader<>() {
      @Override
      public Object load(String key) {
        return "fresh";
      }

      @Override
      public Object reload(String key) {
        try {
          release.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException("interrupted", e);
        }
        return "late";
      }
    };
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null, null);
    ExecutorService loadPool = Executors.newSingleThreadExecutor();
    try {
      BackgroundReloader bounded = new BackgroundReloader(loadPool, Runnable::run, 30L, null);
      context(Runnable::run, bounded, null, null).apply(refresh(2L), new SyncPolicy() {});

      assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
      assertThat(degraded).containsExactly(DegradeReason.TIMEOUT);
    } finally {
      release.countDown();
      loadPool.shutdownNow();
      assertThat(loadPool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  @Test
  void clearFallbackRunsInlineOnRejectedSweepExecutorAndAdmitSkipLeavesResident() {
    resident("old");
    SyncContext rejecting = context(Runnable::run, defaultReloader(), null, null);
    SyncPolicy denyClear = new SyncPolicy() {
      @Override
      public Admission admit(Context context) {
        return Admission.SKIP;
      }
    };
    rejecting.apply(new Batch.Clear(List.of(new SyncEvent(null, SyncType.INVALIDATE_ALL, 10L, 0L))), denyClear);
    assertThat(fixture.rawCache().getIfPresent(KEY)).isNotNull();

    Executor throwingSweep = command -> {
      throw new RejectedExecutionException("saturated");
    };
    SyncContext fallback = new SyncContext(
      fixture.rawCache(),
      lifecycle,
      List.of(),
      null,
      throwingSweep,
      Runnable::run,
      defaultReloader(),
      null,
      null,
      fixture.heatView(),
      null,
      policies
    );
    fallback.fallbackEvict(new SyncEvent(null, SyncType.INVALIDATE_ALL, 20L, 0L));
    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
  }

  private void markLocalHot(String key) {
    fixture.heavyKeeper().addDirect(key, 10L);
  }

  private void resident(Object value) {
    TtlPolicy ttlPolicy = new TtlPolicy(properties);
    fixture
      .rawCache()
      .put(KEY, CacheEntry.create(value, 1L, 60_000L, ttlPolicy.hardExpireAt(60_000L), 0L, Long.MAX_VALUE));
  }

  private void hotResident(Object value) {
    markLocalHot(KEY);
    TtlPolicy ttlPolicy = new TtlPolicy(properties);
    fixture
      .rawCache()
      .put(
        KEY,
        CacheEntry.create(value, 1L, 60_000L, ttlPolicy.hardExpireAt(60_000L), 60_000L, ttlPolicy.softExpireAt(60_000L))
      );
  }

  private static BackgroundReloader openBreakerReloader() {
    CircuitBreaker open = mock(CircuitBreaker.class);
    when(open.tryAcquireStamp()).thenReturn(CircuitBreaker.STAMP_REJECTED);
    CircuitBreakerRegistry registry = mock(CircuitBreakerRegistry.class);
    when(registry.breakerFor(anyString())).thenReturn(open);
    return new BackgroundReloader(Runnable::run, Runnable::run, 30_000L, registry);
  }

  private static BackgroundReloader defaultReloader() {
    return new BackgroundReloader(Runnable::run, Runnable::run, 30_000L, null);
  }

  private SyncContext context(Executor refreshExecutor) {
    return context(refreshExecutor, defaultReloader(), null, null);
  }

  private SyncContext context(
    Executor refreshExecutor,
    BackgroundReloader reloader,
    WarmScheduler scheduler,
    SingleFlight singleFlight
  ) {
    SyncListener hook = new SyncListener() {
      @Override
      public void afterRefresh(SyncEvent event, EntryView entry) {}

      @Override
      public void afterRefreshDegraded(SyncEvent event, DegradeReason reason, DegradeEffect effect) {
        degraded.add(reason);
      }

      @Override
      public void onSkipped(SyncEvent event, SkipReason reason) {
        skips.add(reason);
      }
    };
    return new SyncContext(
      fixture.rawCache(),
      lifecycle,
      List.of(hook),
      singleFlight,
      Runnable::run,
      refreshExecutor,
      reloader,
      null,
      null,
      fixture.heatView(),
      scheduler,
      policies
    );
  }

  private static Batch.Value refresh(long version) {
    return new Batch.Value(new SyncEvent(KEY, SyncType.REFRESH, version, 0L), List.of(), null);
  }

  private static Batch.Value refresh(long version, long coveredInvalidateVersion) {
    SyncEvent winner = new SyncEvent(KEY, SyncType.REFRESH, version, 0L);
    SyncEvent covered = new SyncEvent(KEY, SyncType.INVALIDATE, coveredInvalidateVersion, 0L);
    return new Batch.Value(winner, List.of(covered), covered);
  }

  private static Batch.Value invalidate(long version) {
    return new Batch.Value(new SyncEvent(KEY, SyncType.INVALIDATE, version, 0L), List.of(), null);
  }

  private static final class CountingLoader implements CacheLoader<Object> {

    final AtomicInteger loads = new AtomicInteger();
    final AtomicInteger reloads = new AtomicInteger();
    private final Object value;

    private CountingLoader(Object value) {
      this.value = value;
    }

    @Override
    public Object load(String key) {
      loads.incrementAndGet();
      return value;
    }

    @Override
    public Object reload(String key) {
      reloads.incrementAndGet();
      return value;
    }
  }
}
