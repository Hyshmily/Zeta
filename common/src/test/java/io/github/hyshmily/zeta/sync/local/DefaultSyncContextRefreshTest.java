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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.EntryView;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.EntryDraft;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.NamespacePolicyRegistry;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.sync.local.SyncEvent;
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Pins the peer-REFRESH isolation, cold-key gate, reload choice, dynamic-TTL refusal and
 * the admission actions that must not leave a stale entry behind. */
class DefaultSyncContextRefreshTest {

  private static final String NAMESPACE = "users\u0000";
  private static final String KEY = NAMESPACE + "u-1";

  private Cache<String, CacheEntry> table;
  private EntryLifecycle lifecycle;
  private NamespacePolicyRegistry policies;
  private ZetaProperties properties;
  private HeatView heatView;
  private HotKeyDetector detector;
  private List<SyncSkipReason> skips;

  @BeforeEach
  void setUp() {
    TimeSource.start();
    properties = new ZetaProperties();
    table = Caffeine.newBuilder().build();
    lifecycle = new EntryLifecycle(table, properties);
    policies = new NamespacePolicyRegistry(properties, null);
    detector = mock(HotKeyDetector.class);
    heatView = new HeatView(null, detector);
    skips = new ArrayList<>();
  }

  @Test
  void aColdRefreshOutsideThePrewarmTrigger_shouldNotTouchTheLoader() {
    CacheLoader<String, Object> loader = mock(CacheLoader.class);
    policies.registerProgrammaticNamespace(NAMESPACE, null, null, loader);
    DefaultSyncContext context = context(Runnable::run);

    context.apply(refresh(1L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    verifyNoInteractions(loader);
    assertThat(skips).containsExactly(SyncSkipReason.ABSENT_NOT_PREWARMABLE);
  }

  @Test
  void aColdRefreshWithTheWarmSwitchOff_shouldNotTouchTheLoader() {
    properties.getWarm().setEnabled(false);
    when(detector.contains(KEY)).thenReturn(true);
    CacheLoader<String, Object> loader = mock(CacheLoader.class);
    policies.registerProgrammaticNamespace(NAMESPACE, HeatTrigger.LOCAL, null, loader);
    DefaultSyncContext context = context(Runnable::run);

    context.apply(refresh(1L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    verifyNoInteractions(loader);
    assertThat(skips).containsExactly(SyncSkipReason.ABSENT_NOT_PREWARMABLE);
  }

  @Test
  void aColdRefreshInsideThePrewarmTrigger_shouldReloadOnce() {
    when(detector.contains(KEY)).thenReturn(true);
    CountingLoader loader = new CountingLoader("fresh");
    policies.registerProgrammaticNamespace(NAMESPACE, HeatTrigger.LOCAL, null, loader);
    DefaultSyncContext context = context(Runnable::run);

    context.apply(refresh(1L), new SyncPolicy() {});

    // The task runs off the caller's stack either way, so it uses the background entry point.
    assertThat(loader.reloads.get()).isEqualTo(1);
    assertThat(loader.loads.get()).isZero();
    assertThat(table.getIfPresent(KEY).getValue()).isEqualTo("fresh");
  }

  @Test
  void aRefreshOfAResident_shouldUseReload() {
    resident("old");
    CountingLoader loader = new CountingLoader("new");
    policies.registerProgrammaticNamespace(NAMESPACE, null, null, loader);
    DefaultSyncContext context = context(Runnable::run);

    context.apply(refresh(2L), new SyncPolicy() {});

    assertThat(loader.loads.get()).isZero();
    assertThat(loader.reloads.get()).isEqualTo(1);
    assertThat(table.getIfPresent(KEY).getValue()).isEqualTo("new");
  }

  @Test
  void aFailingRefreshLoader_shouldReportRefreshFailed() {
    resident("old");
    CacheLoader<String, Object> loader = key -> {
      throw new IllegalStateException("source down");
    };
    policies.registerProgrammaticNamespace(NAMESPACE, null, null, loader);
    DefaultSyncContext context = context(Runnable::run);

    context.apply(refresh(2L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(skips).containsExactly(SyncSkipReason.REFRESH_FAILED);
  }

  @Test
  void aRefreshLoaderMiss_shouldReportValueNotFound() {
    resident("old");
    policies.registerProgrammaticNamespace(NAMESPACE, null, null, key -> null);
    DefaultSyncContext context = context(Runnable::run);

    context.apply(refresh(2L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(skips).containsExactly(SyncSkipReason.VALUE_NOT_FOUND);
  }

  @Test
  void aRefreshIsCacheableFailure_shouldReportValueDeclinedByLoader() {
    resident("old");
    CacheLoader<String, Object> loader = new CacheLoader<>() {
      @Override
      public Object load(String key) {
        return "fresh";
      }

      @Override
      public boolean isCacheable(Object value) {
        throw new IllegalStateException("predicate down");
      }
    };
    policies.registerProgrammaticNamespace(NAMESPACE, null, null, loader);
    DefaultSyncContext context = context(Runnable::run);

    context.apply(refresh(2L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(skips).containsExactly(SyncSkipReason.VALUE_DECLINED_BY_LOADER);
  }

  @Test
  void anInvalidateAdmittedAsInvalidateLocal_shouldStillEvict() {
    resident("old");
    DefaultSyncContext context = context(Runnable::run);

    context.apply(
      invalidate(2L),
      new SyncPolicy() {
        @Override
        public SyncAdmission admit(SyncEvent event, EntryView current) {
          return SyncAdmission.INVALIDATE_LOCAL;
        }
      }
    );

    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(skips).isEmpty();
  }

  @Test
  void aRejectedRefreshExecutor_shouldDegradeToVersionedInvalidation() {
    when(detector.contains(KEY)).thenReturn(true);
    CountingLoader loader = new CountingLoader("fresh");
    policies.registerProgrammaticNamespace(NAMESPACE, HeatTrigger.LOCAL, null, loader);
    Executor rejecting = command -> {
      throw new RejectedExecutionException("saturated");
    };
    DefaultSyncContext context = context(rejecting);

    context.apply(refresh(1L), new SyncPolicy() {});

    assertThat(loader.loads.get()).isZero();
    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(skips).containsExactly(SyncSkipReason.REFRESH_REJECTED);
  }

  @Test
  void aWarmSchedulerFailureAfterAPeerWrite_shouldNotDegradeTheAppliedValue() {
    resident("old");
    CountingLoader loader = new CountingLoader("new");
    policies.registerProgrammaticNamespace(NAMESPACE, null, null, loader);
    WarmScheduler scheduler = mock(WarmScheduler.class);
    doThrow(new IllegalStateException("scheduler down"))
      .when(scheduler)
      .scheduleIfEligible(anyString(), any(CacheEntry.class), any());

    context(Runnable::run, scheduler).apply(refresh(2L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY).getValue()).isEqualTo("new");
    assertThat(skips).isEmpty();
  }

  @Test
  void aColdRefreshIntoADynamicTtlNamespace_shouldRefuseToInventTheDefaultTtl() {
    policies.registerAnnotatedNamespace(NAMESPACE, 0L, 0L, true, null, null);
    DefaultSyncContext context = context(Runnable::run);
    SyncEvent message = new SyncEvent(0L, KEY, SyncType.REFRESH, 1L);

    context.apply(new Batch.Value(message, List.of(), null), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(skips).containsExactly(SyncSkipReason.TTL_NOT_PREWARMABLE);
  }

  @Test
  void aRefreshQueuedWhileResident_shouldRecheckColdAdmissionWhenTheEntryIsGone() {
    resident("old");
    CountingLoader loader = new CountingLoader("new");
    policies.registerProgrammaticNamespace(NAMESPACE, null, null, loader);
    List<Runnable> queued = new ArrayList<>();
    DefaultSyncContext context = context(queued::add);

    context.apply(refresh(2L), new SyncPolicy() {});
    assertThat(queued).hasSize(1);

    // The entry is evicted while the task waits in the refresh queue.
    table.invalidate(KEY);
    queued.forEach(Runnable::run);

    assertThat(loader.loads.get()).isZero();
    assertThat(loader.reloads.get()).isZero();
    assertThat(skips).containsExactly(SyncSkipReason.ABSENT_NOT_PREWARMABLE);
  }

  /**
   * The soft-expire degradation leaves the resident serving, so an INVALIDATE the slot absorbed
   * while the refresh was settling cannot ride on that task's own eviction: it has to be applied
   * when the slot closes with no replacement left. Losing it left deleted data in L1 until the hard
   * TTL expired.
   */
  @Test
  void aCoveredInvalidateAbsorbedWhileTheRefreshSettlesStillHardRemovesTheResident() {
    hotResident("old");
    List<Runnable> queued = new ArrayList<>();
    DefaultSyncContext[] holder = new DefaultSyncContext[1];
    CacheLoader<String, Object> loader = new CacheLoader<>() {
      @Override
      public Object load(String key) {
        return null;
      }

      @Override
      public Object reload(String key) {
        // [INVALIDATE(9), REFRESH(10)] lands while the v10 task is in flight: the refresh at the
        // running version wins the batch, so the removal merges into the slot instead of applying.
        holder[0].apply(refresh(10L, 9L), new SyncPolicy() {});
        return null;
      }
    };
    policies.registerProgrammaticNamespace(NAMESPACE, null, null, loader);
    DefaultSyncContext context = context(queued::add);
    holder[0] = context;

    context.apply(refresh(10L), new SyncPolicy() {});
    assertThat(queued).hasSize(1);
    queued.get(0).run();

    assertThat(table.getIfPresent(KEY)).isNull();
  }

  /**
   * A tombstone refuses the value event, not the removal the same batch carried: the covered
   * INVALIDATE still hard-removes the soft-expired resident, exactly as a standalone INVALIDATE at
   * that stamp would have.
   */
  @Test
  void aTombstoneRefusedValueStillAppliesItsCoveredInvalidate() {
    hotResident("old");
    softExpireResident();
    // The earlier soft-expire recorded a tombstone above both messages of the batch.
    lifecycle.recordInvalidation(KEY, 12L);
    DefaultSyncContext context = context(Runnable::run);

    context.apply(refreshWithCoveredInvalidate(11L, 10L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(skips).containsExactly(SyncSkipReason.COVERED_BY_NEWER_EVENT, SyncSkipReason.INVALIDATION_TOMBSTONE);
  }

  /**
   * A refresh the policy declines while a newer one is parked must not evict the resident: its
   * replacement would then be a cold load, refused outright for a namespace that forbids one.
   */
  @Test
  void aSupersededRefreshDeclinedByThePolicyMustNotEvictTheResident() {
    resident("old");
    List<Runnable> queued = new ArrayList<>();
    DefaultSyncContext[] holder = new DefaultSyncContext[1];
    AtomicInteger reloads = new AtomicInteger();
    CacheLoader<String, Object> loader = new CacheLoader<>() {
      @Override
      public Object load(String key) {
        return "v30";
      }

      @Override
      public Object reload(String key) {
        return reloads.incrementAndGet() == 1 ? "v25" : "v30";
      }
    };
    policies.registerProgrammaticNamespace(NAMESPACE, null, null, loader);
    DefaultSyncContext context = context(queued::add);
    holder[0] = context;

    context.apply(
      refresh(25L),
      new SyncPolicy() {
        @Override
        public SyncValueAction settle(SyncEvent event, Object resolvedValue, EntryView current) {
          // A newer REFRESH for the same key arrives while this value is being settled.
          holder[0].apply(refresh(30L), new SyncPolicy() {});
          return SyncValueAction.INVALIDATE;
        }
      }
    );
    assertThat(queued).hasSize(1);
    queued.get(0).run();

    assertThat(reloads.get()).isEqualTo(2);
    assertThat(table.getIfPresent(KEY).getValue()).isEqualTo("v30");
  }

  /**
   * A peer REFRESH used to call the loader directly, so it kept querying a source that the local
   * read path had already stopped calling. The reload path admits through the same breaker: a denied
   * load reaches no source and is reported as a skip, not as another source failure.
   */
  @Test
  void aRefreshSuppressedByTheBreaker_shouldNotCallTheLoader() {
    resident("old");
    CountingLoader loader = new CountingLoader("fresh");
    policies.registerProgrammaticNamespace(NAMESPACE, null, null, loader);

    context(Runnable::run, openBreakerReloader()).apply(refresh(2L), new SyncPolicy() {});

    assertThat(loader.reloads.get()).isZero();
    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(skips).containsExactly(SyncSkipReason.REFRESH_SUPPRESSED_BREAKER);
  }

  /**
   * Without a budget a wedged source owned the refresh worker thread and the key's slot for good.
   * The reload path bounds the load, and a load past its budget degrades like any other failure.
   */
  @Test
  void aRefreshThatOutlivesItsBudget_shouldReportTimeoutAndDegrade() {
    resident("old");
    CacheLoader<String, Object> loader = new CacheLoader<>() {
      @Override
      public Object load(String key) {
        return "fresh";
      }

      @Override
      public Object reload(String key) {
        try {
          Thread.sleep(400L);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException("interrupted", e);
        }
        return "late";
      }
    };
    policies.registerProgrammaticNamespace(NAMESPACE, null, null, loader);
    BackgroundReloader bounded = new BackgroundReloader(Runnable::run, Runnable::run, 30L, null);

    context(Runnable::run, bounded).apply(refresh(2L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(skips).containsExactly(SyncSkipReason.REFRESH_TIMEOUT);
  }

  private void resident(Object value) {
    table.put(KEY, EntryDraft.blank(new TtlPolicy(properties)).value(value).version(1L).ttl(60_000L, 0L).build());
  }

  /** A resident the local detector calls hot, so a load failure degrades by soft-expiring it. */
  private void hotResident(Object value) {
    when(detector.contains(KEY)).thenReturn(true);
    table.put(KEY, EntryDraft.blank(new TtlPolicy(properties)).value(value).version(1L).ttl(60_000L, 60_000L).build());
  }

  /** Closes the soft window without touching the value: the entry stays live but serves as stale. */
  private void softExpireResident() {
    CacheEntry clipped = lifecycle
      .editEntry(table.getIfPresent(KEY))
      .softExpiryAt(TimeSource.monotonicMillis() - 1L)
      .build();
    table.put(KEY, clipped);
  }

  /**
   * A refresh superseded by a newer one must not evict the live resident before its replacement
   * runs: the replacement would then be treated as a cold load, losing both the resident and its
   * declared TTL. The covered removal still has to land when the replacement cannot write.
   */
  @Test
  void aSupersededRefreshMustNotEvictTheResidentBeforeItsReplacementRuns() {
    resident("old");
    List<Runnable> queued = new ArrayList<>();
    AtomicInteger reloads = new AtomicInteger();
    AtomicInteger loads = new AtomicInteger();
    DefaultSyncContext[] holder = new DefaultSyncContext[1];
    CacheLoader<String, Object> loader = new CacheLoader<>() {
      @Override
      public Object load(String key) {
        loads.incrementAndGet();
        return "v30";
      }

      @Override
      public Object reload(String key) {
        int attempt = reloads.incrementAndGet();
        if (attempt == 1) {
          // A newer REFRESH for the same key arrives while the first load is in flight.
          holder[0].apply(refresh(30L), new SyncPolicy() {});
        }
        return attempt == 1 ? "v25" : "v30";
      }
    };
    policies.registerProgrammaticNamespace(NAMESPACE, null, null, loader);
    DefaultSyncContext context = context(queued::add);
    holder[0] = context;

    context.apply(refresh(25L, 20L), new SyncPolicy() {});
    assertThat(queued).hasSize(1);
    queued.get(0).run();

    assertThat(loads.get()).isZero();
    assertThat(reloads.get()).isEqualTo(2);
    assertThat(table.getIfPresent(KEY).getDataVersion()).isEqualTo(30L);
    assertThat(table.getIfPresent(KEY).getValue()).isEqualTo("v30");
  }

  /**
   * A removal whose stamp an earlier removal already covered cannot condemn anything: the entry is
   * gone, and killing the key's flight would drop a load that started after that removal.
   */
  @Test
  void anEvictionForAnAlreadyCoveredStampMustNotDropTheFlight() {
    lifecycle.recordInvalidation(KEY, 100L);
    SingleFlight singleFlight = mock(SingleFlight.class);
    DefaultSyncContext context = context(Runnable::run, null, singleFlight);

    context.fallbackEvict(new SyncEvent(0L, KEY, SyncType.INVALIDATE, 90L));

    assertThat(table.getIfPresent(KEY)).isNull();
    verifyNoInteractions(singleFlight);
  }

  /** A late invalidate for a stamp a clear already covered settles as a skip, not as a removal. */
  @Test
  void aLateInvalidateUnderAnExistingTombstoneShouldBeReportedAsCovered() {
    lifecycle.recordInvalidation(KEY, 100L);
    DefaultSyncContext context = context(Runnable::run, null, mock(SingleFlight.class));

    context.apply(invalidate(90L), new SyncPolicy() {});

    assertThat(skips).containsExactly(SyncSkipReason.INVALIDATION_TOMBSTONE);
  }

  /**
   * A batch whose covered INVALIDATE outranks its own value — the drift inversion a clock-ahead
   * peer produces when the removal is re-stamped above the winner — must not reach the loader. The
   * old order loaded the source, wrote L1, fired {@code afterValueApplied} and then deleted the
   * entry it had just announced.
   */
  @Test
  void aValueOlderThanItsOwnCoveredRemovalNeverRunsTheLoader() {
    resident("old");
    CountingLoader loader = new CountingLoader("new");
    policies.registerProgrammaticNamespace(NAMESPACE, null, null, loader);
    DefaultSyncContext context = context(Runnable::run);

    context.apply(refreshWithCoveredInvalidate(2L, 5L), new SyncPolicy() {});

    assertThat(loader.reloads.get()).as("the value is older than the removal it arrived with").isZero();
    assertThat(loader.loads.get()).isZero();
    assertThat(table.getIfPresent(KEY)).as("the removal still lands").isNull();
    assertThat(skips).contains(SyncSkipReason.COVERED_BY_NEWER_EVENT);
  }

  /**
   * Two Workers forwarding one clear into the same batch must produce one admission and one sweep:
   * the durable watermarks are recorded after the loop, so the duplicate has to be recognized
   * against the batch's own accepted marks.
   */
  @Test
  void aClearForwardedTwiceInOneBatchIsAdmittedOnce() {
    resident("old");
    AtomicInteger admits = new AtomicInteger();
    AtomicInteger clears = new AtomicInteger();
    SyncPolicy policy = new SyncPolicy() {
      @Override
      public SyncAdmission admit(SyncEvent event, EntryView current) {
        admits.incrementAndGet();
        return SyncAdmission.PROCEED;
      }
    };
    SyncHook hook = new SyncHook() {
      @Override
      public void afterClear(List<SyncEvent> events, int affectedEntries) {
        clears.incrementAndGet();
      }

      @Override
      public void onSkipped(SyncEvent event, SyncSkipReason reason) {
        skips.add(reason);
      }
    };
    DefaultSyncContext context = new DefaultSyncContext(
      table,
      null,
      lifecycle,
      List.of(hook),
      null,
      Runnable::run,
      Runnable::run,
      defaultReloader(),
      null,
      heatView,
      null,
      policies
    );

    SyncEvent clear = new SyncEvent(0L, null, SyncType.INVALIDATE_ALL, 100L);
    context.apply(new Batch.Clear(List.of(clear, clear)), policy);

    assertThat(admits.get()).as("the duplicate is recognized before the policy").isEqualTo(1);
    assertThat(clears.get()).isEqualTo(1);
    assertThat(skips).containsExactly(SyncSkipReason.INVALIDATION_TOMBSTONE);
    assertThat(table.getIfPresent(KEY)).isNull();
  }

  private DefaultSyncContext context(Executor refreshExecutor) {
    return context(refreshExecutor, null, null);
  }

  private DefaultSyncContext context(Executor refreshExecutor, WarmScheduler scheduler) {
    return context(refreshExecutor, scheduler, null);
  }

  private DefaultSyncContext context(Executor refreshExecutor, BackgroundReloader reloader) {
    return context(refreshExecutor, reloader, null, null);
  }

  /** A reloader whose every shard denies admission, i.e. an open breaker. */
  private static BackgroundReloader openBreakerReloader() {
    CircuitBreaker open = mock(CircuitBreaker.class);
    when(open.tryAcquireStamp()).thenReturn(CircuitBreaker.STAMP_REJECTED);
    CircuitBreakerRegistry registry = mock(CircuitBreakerRegistry.class);
    when(registry.breakerFor(anyString())).thenReturn(open);
    return new BackgroundReloader(Runnable::run, Runnable::run, 30_000L, registry);
  }

  private DefaultSyncContext context(Executor refreshExecutor, WarmScheduler scheduler, SingleFlight singleFlight) {
    return context(refreshExecutor, defaultReloader(), scheduler, singleFlight);
  }

  private DefaultSyncContext context(
    Executor refreshExecutor,
    BackgroundReloader reloader,
    WarmScheduler scheduler,
    SingleFlight singleFlight
  ) {
    SyncHook hook = new SyncHook() {
      @Override
      public void afterValueApplied(SyncEvent event, EntryView entry) {}

      @Override
      public void afterValueDegraded(SyncEvent event, SyncSkipReason reason) {
        skips.add(reason);
      }

      @Override
      public void onSkipped(SyncEvent event, SyncSkipReason reason) {
        skips.add(reason);
      }
    };
    return new DefaultSyncContext(
      table,
      null,
      lifecycle,
      List.of(hook),
      singleFlight,
      Runnable::run,
      refreshExecutor,
      reloader,
      null,
      heatView,
      scheduler,
      policies
    );
  }

  /** A direct load executor keeps the refresh inline with the task the test runs. */
  private static BackgroundReloader defaultReloader() {
    return new BackgroundReloader(Runnable::run, Runnable::run, 30_000L, null);
  }

  private static Batch.Value refresh(long version) {
    SyncEvent message = new SyncEvent(0L, KEY, SyncType.REFRESH, version);
    return new Batch.Value(message, List.of(), null);
  }

  private static Batch.Value refresh(long version, long coveredInvalidateVersion) {
    SyncEvent winner = new SyncEvent(0L, KEY, SyncType.REFRESH, version);
    SyncEvent covered = new SyncEvent(0L, KEY, SyncType.INVALIDATE, coveredInvalidateVersion);
    return new Batch.Value(winner, List.of(covered), covered);
  }

  private static Batch.Value invalidate(long version) {
    SyncEvent message = new SyncEvent(0L, KEY, SyncType.INVALIDATE, version);
    return new Batch.Value(message, List.of(), null);
  }

  private static Batch.Value refreshWithCoveredInvalidate(long version, long coveredInvalidateVersion) {
    SyncEvent winner = new SyncEvent(0L, KEY, SyncType.REFRESH, version);
    SyncEvent covered = new SyncEvent(0L, KEY, SyncType.INVALIDATE, coveredInvalidateVersion);
    return new Batch.Value(winner, List.of(covered), covered);
  }

  private static final class CountingLoader implements CacheLoader<String, Object> {

    private final AtomicInteger loads = new AtomicInteger();
    private final AtomicInteger reloads = new AtomicInteger();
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
