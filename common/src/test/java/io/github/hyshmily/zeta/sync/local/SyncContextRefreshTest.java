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
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.sync.local.SyncHook.DegradeEffect;
import io.github.hyshmily.zeta.sync.local.SyncHook.DegradeReason;
import io.github.hyshmily.zeta.sync.local.SyncHook.SkipReason;
import io.github.hyshmily.zeta.sync.local.SyncPolicy.Admission;
import io.github.hyshmily.zeta.sync.local.SyncPolicy.ValueAction;
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Pins peer-REFRESH isolation, the cold-key gate, reload choice, clear runs, and the admission
 * actions that must not leave a stale entry behind.
 */
class SyncContextRefreshTest {

  private static final KeyPattern PATTERN = KeyPattern.parse("users:*");
  private static final String KEY = "users:u-1";

  private Cache<String, CacheEntry> table;
  private EntryLifecycle lifecycle;
  private KeyPolicyRegistry policies;
  private ZetaProperties properties;
  private HeatView heatView;
  private HotKeyDetector detector;
  private List<SkipReason> skips;
  private List<DegradeReason> degraded;

  @BeforeEach
  void setUp() {
    TimeSource.start();
    properties = new ZetaProperties();
    table = Caffeine.newBuilder().build();
    lifecycle = new EntryLifecycle(table, properties);
    policies = new KeyPolicyRegistry(properties, null);
    detector = mock(HotKeyDetector.class);
    heatView = new HeatView(null, detector);
    skips = new ArrayList<>();
    degraded = new ArrayList<>();
  }

  @Test
  void aColdRefreshOutsideThePrewarmTrigger_shouldNotTouchTheLoader() {
    CacheLoader<String, Object> loader = mock(CacheLoader.class);
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null);
    SyncContext context = context(Runnable::run);

    context.apply(refresh(1L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    verifyNoInteractions(loader);
    assertThat(degraded).containsExactly(DegradeReason.ABSENT_NOT_PREWARMABLE);
  }

  @Test
  void aColdRefreshWithTheWarmSwitchOff_shouldNotTouchTheLoader() {
    properties.getWarm().setEnabled(false);
    when(detector.contains(KEY)).thenReturn(true);
    CacheLoader<String, Object> loader = mock(CacheLoader.class);
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, null, loader, null);
    SyncContext context = context(Runnable::run);

    context.apply(refresh(1L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    verifyNoInteractions(loader);
    assertThat(degraded).containsExactly(DegradeReason.ABSENT_NOT_PREWARMABLE);
  }

  @Test
  void aColdRefreshInsideThePrewarmTrigger_shouldReloadOnce() {
    when(detector.contains(KEY)).thenReturn(true);
    CountingLoader loader = new CountingLoader("fresh");
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, null, loader, null);
    SyncContext context = context(Runnable::run);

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
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null);
    SyncContext context = context(Runnable::run);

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
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null);
    SyncContext context = context(Runnable::run);

    context.apply(refresh(2L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(degraded).containsExactly(DegradeReason.REFRESH_FAILED);
  }

  @Test
  void aRefreshLoaderMiss_shouldReportValueNotFound() {
    resident("old");
    policies.registerProgrammaticPattern(PATTERN, null, null, key -> null, null);
    SyncContext context = context(Runnable::run);

    context.apply(refresh(2L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(degraded).containsExactly(DegradeReason.VALUE_NOT_FOUND);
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
      public boolean isCacheable(String key, Object value) {
        throw new IllegalStateException("predicate down");
      }
    };
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null);
    SyncContext context = context(Runnable::run);

    context.apply(refresh(2L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(degraded).containsExactly(DegradeReason.VALUE_DECLINED_BY_LOADER);
  }

  @Test
  void anInvalidateAdmittedAsInvalidateLocal_shouldStillEvict() {
    resident("old");
    SyncContext context = context(Runnable::run);

    context.apply(
      invalidate(2L),
      new SyncPolicy() {
        @Override
        public Admission admit(Context context) {
          return Admission.INVALIDATE_LOCAL;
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
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, null, loader, null);
    Executor rejecting = command -> {
      throw new RejectedExecutionException("saturated");
    };
    SyncContext context = context(rejecting);

    context.apply(refresh(1L), new SyncPolicy() {});

    assertThat(loader.loads.get()).isZero();
    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(degraded).containsExactly(DegradeReason.REFRESH_REJECTED);
  }

  @Test
  void aWarmSchedulerFailureAfterAPeerWrite_shouldNotDegradeTheAppliedValue() {
    resident("old");
    CountingLoader loader = new CountingLoader("new");
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null);
    WarmScheduler scheduler = mock(WarmScheduler.class);
    doThrow(new IllegalStateException("scheduler down"))
      .when(scheduler)
      .scheduleIfEligible(anyString(), any(CacheEntry.class), any());

    context(Runnable::run, scheduler).apply(refresh(2L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY).getValue()).isEqualTo("new");
    assertThat(skips).isEmpty();
  }

  @Test
  void aRefreshQueuedWhileResident_shouldRecheckColdAdmissionWhenTheEntryIsGone() {
    resident("old");
    CountingLoader loader = new CountingLoader("new");
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null);
    List<Runnable> queued = new ArrayList<>();
    SyncContext context = context(queued::add);

    context.apply(refresh(2L), new SyncPolicy() {});
    assertThat(queued).hasSize(1);

    // The entry is evicted while the task waits in the refresh queue.
    table.invalidate(KEY);
    queued.forEach(Runnable::run);

    assertThat(loader.loads.get()).isZero();
    assertThat(loader.reloads.get()).isZero();
    assertThat(degraded).containsExactly(DegradeReason.ABSENT_NOT_PREWARMABLE);
  }

  /**
   * The soft-expire degradation leaves the resident serving, so an INVALIDATE the slot absorbs
   * while the refresh is settling cannot ride on that task's own eviction: it must apply when the
   * slot closes with no replacement left so deleted data is never left in L1 until hard expiry.
   */
  @Test
  void aCoveredInvalidateAbsorbedWhileTheRefreshSettlesStillHardRemovesTheResident() {
    hotResident("old");
    List<Runnable> queued = new ArrayList<>();
    SyncContext[] holder = new SyncContext[1];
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
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null);
    SyncContext context = context(queued::add);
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
    SyncContext context = context(Runnable::run);

    context.apply(refresh(11L, 10L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(skips).containsExactly(SkipReason.COVERED_BY_NEWER_EVENT, SkipReason.INVALIDATION_TOMBSTONE);
  }

  /**
   * A refresh the policy declines while a newer one is parked must not evict the resident: its
   * replacement would then be a cold load, refused outright for a pattern that forbids one.
   */
  @Test
  void aSupersededRefreshDeclinedByThePolicyMustNotEvictTheResident() {
    resident("old");
    List<Runnable> queued = new ArrayList<>();
    SyncContext[] holder = new SyncContext[1];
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
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null);
    SyncContext context = context(queued::add);
    holder[0] = context;

    context.apply(
      refresh(25L),
      new SyncPolicy() {
        @Override
        public ValueAction settle(Context context, Object resolvedValue) {
          // A newer REFRESH for the same key arrives while this value is being settled.
          holder[0].apply(refresh(30L), new SyncPolicy() {});
          return ValueAction.INVALIDATE;
        }
      }
    );
    assertThat(queued).hasSize(1);
    queued.get(0).run();

    assertThat(reloads.get()).isEqualTo(2);
    assertThat(table.getIfPresent(KEY).getValue()).isEqualTo("v30");
  }

  /**
   * A peer REFRESH shares the breaker-gated reload path with local reads: a denied load reaches no
   * source and degrades with {@link DegradeReason#REFRESH_SUPPRESSED_BREAKER}.
   */
  @Test
  void aRefreshSuppressedByTheBreaker_shouldNotCallTheLoader() {
    resident("old");
    CountingLoader loader = new CountingLoader("fresh");
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null);

    context(Runnable::run, openBreakerReloader()).apply(refresh(2L), new SyncPolicy() {});

    assertThat(loader.reloads.get()).isZero();
    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(degraded).containsExactly(DegradeReason.REFRESH_SUPPRESSED_BREAKER);
  }

  /**
   * The reload path bounds a slow source to its budget so a wedged origin cannot pin the refresh
   * worker thread and the key's slot indefinitely; a timeout degrades like any other load failure.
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
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null);
    BackgroundReloader bounded = new BackgroundReloader(Runnable::run, Runnable::run, 30L, null);

    context(Runnable::run, bounded).apply(refresh(2L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(degraded).containsExactly(DegradeReason.REFRESH_TIMEOUT);
  }

  @Test
  void thePolicyContextExposesHeatThePrefixAndThePatternPolicy() {
    String typedKey = "users:vip:42";
    when(detector.contains(typedKey)).thenReturn(true);
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, HeatTrigger.CLUSTER, key -> "v", null);
    SyncContext context = context(Runnable::run);
    AtomicReference<SyncPolicy.Context> seen = new AtomicReference<>();

    context.apply(
      new Batch.Value(new SyncEvent(1L, typedKey, SyncType.INVALIDATE, 2L), List.of(), null),
      new SyncPolicy() {
        @Override
        public Admission admit(Context ctx) {
          seen.set(ctx);
          return Admission.PROCEED;
        }
      }
    );

    SyncPolicy.Context ctx = seen.get();
    assertThat(ctx).as("the policy was consulted").isNotNull();
    assertThat(ctx.event().key()).isEqualTo(typedKey);
    // The key is the caller's own text: a policy reads it and tests prefixes, it never decodes.
    assertThat(ctx.event().affectsPrefix("users:")).isTrue();
    assertThat(ctx.event().affectsPrefix("orders:")).isFalse();
    assertThat(ctx.isLocalHot()).isTrue();
    assertThat(ctx.isClusterHot()).isFalse();
    assertThat(ctx.policy()).isNotNull();
    // The nearest declared pattern governs a narrower key.
    assertThat(ctx.policy().prewarm()).isEqualTo(HeatTrigger.LOCAL);
    assertThat(ctx.policy().prewarmSource()).isEqualTo(KeyPolicyView.Source.PROGRAMMATIC);
    assertThat(ctx.policy().hasLoader()).isTrue();
  }

  @Test
  void aClearPolicyContextNamesNoKeyAndNoPolicy() {
    SyncContext context = context(Runnable::run);
    AtomicReference<SyncPolicy.Context> seen = new AtomicReference<>();

    context.apply(
      new Batch.Clear(List.of(new SyncEvent(1L, null, SyncType.INVALIDATE_ALL, 2L))),
      new SyncPolicy() {
        @Override
        public Admission admit(Context ctx) {
          seen.set(ctx);
          return Admission.PROCEED;
        }
      }
    );

    SyncPolicy.Context ctx = seen.get();
    assertThat(ctx).as("the policy was consulted").isNotNull();
    assertThat(ctx.entry()).isNull();
    assertThat(ctx.isHot()).isFalse();
    assertThat(ctx.policy()).as("a table-wide clear names no pattern").isNull();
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
    SyncContext[] holder = new SyncContext[1];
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
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null);
    SyncContext context = context(queued::add);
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
   * gone, and touching SingleFlight or WarmScheduler would disturb post-invalidation loads or
   * renewals.
   */
  @Test
  void anEvictionForAnAlreadyCoveredStampMustNotDropTheFlight() {
    lifecycle.recordInvalidation(KEY, 100L);
    SingleFlight singleFlight = mock(SingleFlight.class);
    WarmScheduler scheduler = mock(WarmScheduler.class);
    SyncContext context = context(Runnable::run, scheduler, singleFlight);

    context.fallbackEvict(new SyncEvent(0L, KEY, SyncType.INVALIDATE, 90L));

    assertThat(table.getIfPresent(KEY)).isNull();
    verifyNoInteractions(singleFlight, scheduler);
  }

  /** A late invalidate for a stamp a clear already covered settles as a skip, not as a removal. */
  @Test
  void aLateInvalidateUnderAnExistingTombstoneShouldBeReportedAsCovered() {
    lifecycle.recordInvalidation(KEY, 100L);
    SyncContext context = context(Runnable::run, null, mock(SingleFlight.class));

    context.apply(invalidate(90L), new SyncPolicy() {});

    assertThat(skips).containsExactly(SkipReason.INVALIDATION_TOMBSTONE);
  }

  /**
   * A batch whose covered INVALIDATE outranks its own value (after drift re-stamping) must settle
   * before reaching the loader: the removal lands directly and no value load or announcement runs.
   */
  @Test
  void aValueOlderThanItsOwnCoveredRemovalNeverRunsTheLoader() {
    resident("old");
    CountingLoader loader = new CountingLoader("new");
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null);
    SyncContext context = context(Runnable::run);

    context.apply(refresh(2L, 5L), new SyncPolicy() {});

    assertThat(loader.reloads.get()).as("the value is older than the removal it arrived with").isZero();
    assertThat(loader.loads.get()).isZero();
    assertThat(table.getIfPresent(KEY)).as("the removal still lands").isNull();
    assertThat(skips).contains(SkipReason.COVERED_BY_NEWER_EVENT);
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
      public Admission admit(Context context) {
        admits.incrementAndGet();
        return Admission.PROCEED;
      }
    };
    SyncHook hook = new SyncHook() {
      @Override
      public void afterClear(List<SyncEvent> events, int affectedEntries) {
        clears.incrementAndGet();
      }

      @Override
      public void onSkipped(SyncEvent event, SkipReason reason) {
        skips.add(reason);
      }
    };
    SyncContext context = new SyncContext(
      table,
      lifecycle,
      List.of(hook),
      null,
      Runnable::run,
      Runnable::run,
      defaultReloader(),
      null,
      null,
      heatView,
      null,
      policies
    );

    SyncEvent clear = new SyncEvent(0L, null, SyncType.INVALIDATE_ALL, 100L);
    context.apply(new Batch.Clear(List.of(clear, clear)), policy);

    assertThat(admits.get()).as("the duplicate is recognized before the policy").isEqualTo(1);
    assertThat(clears.get()).isEqualTo(1);
    assertThat(skips).containsExactly(SkipReason.INVALIDATION_TOMBSTONE);
    assertThat(table.getIfPresent(KEY)).isNull();
  }

  @Test
  void aRefreshWithNoDeclaredLoader_shouldReportNoLoader() {
    resident("old");
    SyncContext context = context(Runnable::run);

    context.apply(refresh(2L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).isNull();
    assertThat(degraded).containsExactly(DegradeReason.NO_LOADER);
  }

  @Test
  void aPrefixClearPolicyContext_shouldReportFalseHeatWhileResolvingThePrefixPolicy() {
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, HeatTrigger.CLUSTER, key -> "v", null);
    when(detector.contains("users:")).thenReturn(true);
    AtomicReference<SyncPolicy.Context> observed = new AtomicReference<>();
    SyncPolicy policy = new SyncPolicy() {
      @Override
      public Admission admit(Context context) {
        observed.set(context);
        return Admission.PROCEED;
      }
    };

    context(Runnable::run).apply(
      new Batch.Clear(List.of(new SyncEvent(1L, "users:", SyncType.INVALIDATE_PREFIX, 10L))),
      policy
    );

    SyncPolicy.Context ctx = observed.get();
    assertThat(ctx).isNotNull();
    assertThat(ctx.isLocalHot()).isFalse();
    assertThat(ctx.isClusterHot()).isFalse();
    assertThat(ctx.isHot()).isFalse();
    assertThat(ctx.policy()).isNotNull();
    assertThat(ctx.policy().prewarm()).isEqualTo(HeatTrigger.LOCAL);
  }

  @Test
  void aClearRunSubsumedByWiderPrefix_shouldReportCoveringStampWithoutRegressingToFullClear() {
    List<SyncEvent> cleared = new ArrayList<>();
    SyncHook hook = new SyncHook() {
      @Override
      public void afterClear(List<SyncEvent> events, int affectedEntries) {
        cleared.addAll(events);
      }

      @Override
      public void onSkipped(SyncEvent event, SkipReason reason) {
        skips.add(reason);
      }
    };
    SyncContext context = new SyncContext(
      table,
      lifecycle,
      List.of(hook),
      null,
      Runnable::run,
      Runnable::run,
      defaultReloader(),
      null,
      null,
      heatView,
      null,
      policies
    );

    context.apply(
      new Batch.Clear(
        List.of(
          new SyncEvent(1L, null, SyncType.INVALIDATE_ALL, 5L),
          new SyncEvent(2L, "users:vip:", SyncType.INVALIDATE_PREFIX, 9L),
          new SyncEvent(3L, "users:", SyncType.INVALIDATE_PREFIX, 10L)
        )
      ),
      new SyncPolicy() {}
    );

    assertThat(skips).isEmpty();
    assertThat(cleared).extracting(SyncEvent::version).containsExactly(5L, 10L, 10L);
  }

  @Test
  void aClearRunWithConcurrentlyCoveredPrefix_shouldSkipThatPrefixInsteadOfReportingFullStamp() {
    List<SyncEvent> cleared = new ArrayList<>();
    SyncHook hook = new SyncHook() {
      @Override
      public void afterClear(List<SyncEvent> events, int affectedEntries) {
        cleared.addAll(events);
      }

      @Override
      public void onSkipped(SyncEvent event, SkipReason reason) {
        skips.add(reason);
      }
    };
    SyncPolicy racingPolicy = new SyncPolicy() {
      @Override
      public Admission admit(Context ctx) {
        if (ctx.event().type() == SyncType.INVALIDATE_PREFIX) {
          // Simulate a concurrent local prefix clear landing between admission and watermark record.
          lifecycle.recordPrefixClear("users:", 12L);
        }
        return Admission.PROCEED;
      }
    };
    SyncContext context = new SyncContext(
      table,
      lifecycle,
      List.of(hook),
      null,
      Runnable::run,
      Runnable::run,
      defaultReloader(),
      null,
      null,
      heatView,
      null,
      policies
    );

    context.apply(
      new Batch.Clear(
        List.of(
          new SyncEvent(1L, null, SyncType.INVALIDATE_ALL, 5L),
          new SyncEvent(2L, "users:", SyncType.INVALIDATE_PREFIX, 10L)
        )
      ),
      racingPolicy
    );

    assertThat(cleared).extracting(SyncEvent::type).containsExactly(SyncType.INVALIDATE_ALL);
    assertThat(cleared).extracting(SyncEvent::version).containsExactly(5L);
    assertThat(skips).containsExactly(SkipReason.INVALIDATION_TOMBSTONE);
  }

  @Test
  void aCoveredRemovalInBatch_shouldFoldIntoStrictlyNewerInFlightRefreshWithoutEvicting() {
    resident("old");
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.OFF, null, new CountingLoader("fresh"), null);
    List<Runnable> queued = new ArrayList<>();
    SyncContext context = context(queued::add);

    // Park a v20 refresh in flight while the resident is still live.
    context.apply(refresh(20L), new SyncPolicy() {});
    assertThat(queued).hasSize(1);

    // A stale batch whose covered removal (10) outranks its value (5) is strictly below v20.
    context.apply(refresh(5L, 10L), new SyncPolicy() {});

    assertThat(table.getIfPresent(KEY)).as("must not evict the live resident under v20").isNotNull();
    assertThat(skips).contains(SkipReason.COVERED_BY_NEWER_EVENT);

    queued.get(0).run();
    assertThat(table.getIfPresent(KEY).getValue()).isEqualTo("fresh");
    assertThat(table.getIfPresent(KEY).getDataVersion()).isEqualTo(20L);
  }

  @Test
  void policyContext_isKeepWarmArmed_reportsLiveKeyAndFalseForClears() {
    resident("old");
    WarmScheduler scheduler = mock(WarmScheduler.class);
    when(scheduler.isArmed(KEY)).thenReturn(true);
    when(scheduler.isArmed("users:")).thenReturn(true);
    SyncContext context = context(Runnable::run, scheduler);
    List<Boolean> observed = new ArrayList<>();
    SyncPolicy observer = new SyncPolicy() {
      @Override
      public Admission admit(Context ctx) {
        observed.add(ctx.isKeepWarmArmed());
        return Admission.SKIP;
      }
    };

    context.apply(invalidate(10L), observer);
    context.apply(new Batch.Clear(List.of(new SyncEvent(2L, "users:", SyncType.INVALIDATE_PREFIX, 11L))), observer);
    context.apply(new Batch.Clear(List.of(new SyncEvent(3L, null, SyncType.INVALIDATE_ALL, 12L))), observer);

    assertThat(observed).containsExactly(true, false, false);
  }

  private SyncContext context(Executor refreshExecutor) {
    return context(refreshExecutor, null, null);
  }

  private SyncContext context(Executor refreshExecutor, WarmScheduler scheduler) {
    return context(refreshExecutor, scheduler, null);
  }

  private SyncContext context(Executor refreshExecutor, BackgroundReloader reloader) {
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

  private SyncContext context(Executor refreshExecutor, WarmScheduler scheduler, SingleFlight singleFlight) {
    return context(refreshExecutor, defaultReloader(), scheduler, singleFlight);
  }

  private SyncContext context(
    Executor refreshExecutor,
    BackgroundReloader reloader,
    WarmScheduler scheduler,
    SingleFlight singleFlight
  ) {
    SyncHook hook = new SyncHook() {
      @Override
      public void afterValueApplied(SyncEvent event, EntryView entry) {}

      @Override
      public void afterValueDegraded(SyncEvent event, DegradeReason reason, DegradeEffect effect) {
        degraded.add(reason);
      }

      @Override
      public void onSkipped(SyncEvent event, SkipReason reason) {
        skips.add(reason);
      }
    };
    return new SyncContext(
      table,
      lifecycle,
      List.of(hook),
      singleFlight,
      Runnable::run,
      refreshExecutor,
      reloader,
      null,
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
