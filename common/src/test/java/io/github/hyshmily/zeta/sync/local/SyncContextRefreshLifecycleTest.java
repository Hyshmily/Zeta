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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.sync.SyncEvent;
import io.github.hyshmily.zeta.sync.SyncListener;
import io.github.hyshmily.zeta.sync.SyncListener.DegradeEffect;
import io.github.hyshmily.zeta.sync.SyncListener.DegradeReason;
import io.github.hyshmily.zeta.sync.SyncListener.SkipReason;
import io.github.hyshmily.zeta.sync.SyncPolicy;
import io.github.hyshmily.zeta.sync.SyncPolicy.Admission;
import io.github.hyshmily.zeta.sync.SyncPolicy.ValueAction;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Pins peer-REFRESH admission, reload choice, superseding refresh behavior, policy context views,
 * and clear-run deduplication/subsumption.
 */
@ZetaContractTest
class SyncContextRefreshLifecycleTest {

  private static final KeyPattern PATTERN = KeyPattern.parse("users:*");
  private static final String KEY = "users:u-1";

  private ZetaFixture fixture;
  private ZetaCacheProperties properties;
  private ZetaWarmProperties warmProperties;
  private EntryLifecycle lifecycle;
  private KeyPolicyStore policies;
  private List<SkipReason> skips;
  private List<DegradeReason> degraded;

  @BeforeEach
  void setUp(VirtualClock clock) {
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
  void coldRefreshOutsidePrewarmTriggerDoesNotTouchLoader() {
    CountingLoader loader = new CountingLoader("fresh");
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null, null);

    context(Runnable::run).apply(refresh(1L), new SyncPolicy() {});

    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
    assertThat(loader.loads).hasValue(0);
    assertThat(loader.reloads).hasValue(0);
    assertThat(degraded).containsExactly(DegradeReason.NOT_PREWARMABLE);
  }

  @Test
  void coldRefreshWithWarmSwitchOffDoesNotTouchLoader() {
    warmProperties.setEnabled(false);
    markLocalHot(KEY);
    CountingLoader loader = new CountingLoader("fresh");
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, null, loader, null, null);

    context(Runnable::run).apply(refresh(1L), new SyncPolicy() {});

    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
    assertThat(loader.loads).hasValue(0);
    assertThat(loader.reloads).hasValue(0);
    assertThat(degraded).containsExactly(DegradeReason.NOT_PREWARMABLE);
  }

  @Test
  void coldRefreshInsidePrewarmTriggerReloadsOnce() {
    markLocalHot(KEY);
    CountingLoader loader = new CountingLoader("fresh");
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, null, loader, null, null);

    context(Runnable::run).apply(refresh(1L), new SyncPolicy() {});

    assertThat(loader.reloads).hasValue(1);
    assertThat(loader.loads).hasValue(0);
    assertThat(fixture.rawCache().getIfPresent(KEY).value()).isEqualTo("fresh");
  }

  @Test
  void refreshOfResidentUsesReload() {
    resident("old");
    CountingLoader loader = new CountingLoader("new");
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null, null);

    context(Runnable::run).apply(refresh(2L), new SyncPolicy() {});

    assertThat(loader.loads).hasValue(0);
    assertThat(loader.reloads).hasValue(1);
    assertThat(fixture.rawCache().getIfPresent(KEY).value()).isEqualTo("new");
  }

  @Test
  void invalidateAdmittedAsInvalidateLocalStillEvicts() {
    resident("old");

    context(Runnable::run).apply(
      invalidate(2L),
      new SyncPolicy() {
        @Override
        public Admission admit(Context ctx) {
          return Admission.INVALIDATE;
        }
      }
    );

    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
    assertThat(skips).isEmpty();
  }

  @Test
  void refreshQueuedWhileResidentRechecksColdAdmissionWhenEntryIsGone() {
    resident("old");
    CountingLoader loader = new CountingLoader("new");
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null, null);
    List<Runnable> queued = new ArrayList<>();

    context(queued::add).apply(refresh(2L), new SyncPolicy() {});
    assertThat(queued).hasSize(1);

    fixture.rawCache().invalidate(KEY);
    queued.forEach(Runnable::run);

    assertThat(loader.loads).hasValue(0);
    assertThat(loader.reloads).hasValue(0);
    assertThat(degraded).containsExactly(DegradeReason.NOT_PREWARMABLE);
  }

  @Test
  void supersededRefreshDoesNotEvictResidentBeforeReplacementRuns() {
    resident("old");
    List<Runnable> queued = new ArrayList<>();
    AtomicInteger reloads = new AtomicInteger();
    AtomicInteger loads = new AtomicInteger();
    SyncContext[] holder = new SyncContext[1];
    CacheLoader<Object> loader = new CacheLoader<>() {
      @Override
      public Object load(String key) {
        loads.incrementAndGet();
        return "v30";
      }

      @Override
      public Object reload(String key) {
        int attempt = reloads.incrementAndGet();
        if (attempt == 1) {
          holder[0].apply(refresh(30L), new SyncPolicy() {});
        }
        return attempt == 1 ? "v25" : "v30";
      }
    };
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null, null);
    SyncContext context = context(queued::add);
    holder[0] = context;

    context.apply(refresh(25L, 20L), new SyncPolicy() {});
    assertThat(queued).hasSize(1);
    queued.get(0).run();

    assertThat(loads).hasValue(0);
    assertThat(reloads).hasValue(2);
    assertThat(fixture.rawCache().getIfPresent(KEY).dataVersion()).isEqualTo(30L);
    assertThat(fixture.rawCache().getIfPresent(KEY).value()).isEqualTo("v30");
  }

  @Test
  void supersededRefreshDeclinedByPolicyDoesNotEvictResident() {
    resident("old");
    List<Runnable> queued = new ArrayList<>();
    SyncContext[] holder = new SyncContext[1];
    AtomicInteger reloads = new AtomicInteger();
    CacheLoader<Object> loader = new CacheLoader<>() {
      @Override
      public Object load(String key) {
        return "v30";
      }

      @Override
      public Object reload(String key) {
        return reloads.incrementAndGet() == 1 ? "v25" : "v30";
      }
    };
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null, null);
    SyncContext context = context(queued::add);
    holder[0] = context;

    context.apply(
      refresh(25L),
      new SyncPolicy() {
        @Override
        public ValueAction settle(Context ctx, Object resolvedValue) {
          holder[0].apply(refresh(30L), new SyncPolicy() {});
          return ValueAction.INVALIDATE;
        }
      }
    );
    assertThat(queued).hasSize(1);
    queued.get(0).run();

    assertThat(reloads).hasValue(2);
    assertThat(fixture.rawCache().getIfPresent(KEY).value()).isEqualTo("v30");
  }

  @Test
  void defaultSyncPolicySingletonProceedsAndAppliesValueUnchanged() {
    assertThat(SyncPolicy.defaults()).isSameAs(SyncPolicy.DEFAULT);
    resident("old");
    CountingLoader loader = new CountingLoader("loaded");
    policies.registerProgrammaticPattern(PATTERN, null, null, loader, null, null);
    List<Runnable> queued = new ArrayList<>();
    SyncContext context = context(queued::add);

    context.apply(refresh(10L), SyncPolicy.defaults());
    assertThat(queued).hasSize(1);
    queued.get(0).run();

    assertThat(fixture.rawCache().getIfPresent(KEY).value()).isEqualTo("loaded");
    context.apply(invalidate(11L), SyncPolicy.defaults());
    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
  }

  @Test
  void policyContextExposesHeatPrefixPatternPolicyAndKeepWarmState() {
    String typedKey = "users:vip:42";
    markLocalHot(typedKey);
    markLocalHot("users:");
    resident("old");
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, HeatTrigger.CLUSTER, key -> "v", null, null);

    WarmScheduler scheduler = mock(WarmScheduler.class);
    when(scheduler.isArmed(KEY)).thenReturn(true);
    when(scheduler.isArmed("users:")).thenReturn(true);
    SyncContext context = context(Runnable::run, scheduler);

    AtomicReference<SyncPolicy.Context> valueSeen = new AtomicReference<>();
    context.apply(
      new Batch.Value(new SyncEvent(typedKey, SyncType.INVALIDATE, 2L, 1L), List.of(), null),
      capturePolicy(valueSeen)
    );
    SyncPolicy.Context valueCtx = valueSeen.get();
    assertThat(valueCtx.event().affectsPrefix("users:")).isTrue();
    assertThat(valueCtx.event().affectsPrefix("orders:")).isFalse();
    assertThat(valueCtx.isLocalHot()).isTrue();
    assertThat(valueCtx.isClusterHot()).isFalse();
    assertThat(valueCtx.policy().prewarm()).isEqualTo(HeatTrigger.LOCAL);
    assertThat(valueCtx.policy().prewarmSource()).isEqualTo(KeyPolicyView.Source.PROGRAMMATIC);
    assertThat(valueCtx.policy().hasLoader()).isTrue();

    AtomicReference<SyncPolicy.Context> clearSeen = new AtomicReference<>();
    context.apply(
      new Batch.Clear(List.of(new SyncEvent(null, SyncType.INVALIDATE_ALL, 2L, 1L))),
      capturePolicy(clearSeen)
    );
    assertThat(clearSeen.get().entry()).isNull();
    assertThat(clearSeen.get().isHot()).isFalse();
    assertThat(clearSeen.get().policy()).isNull();

    AtomicReference<SyncPolicy.Context> prefixSeen = new AtomicReference<>();
    context.apply(
      new Batch.Clear(List.of(new SyncEvent("users:", SyncType.INVALIDATE_PREFIX, 10L, 1L))),
      capturePolicy(prefixSeen)
    );
    assertThat(prefixSeen.get().isLocalHot()).isFalse();
    assertThat(prefixSeen.get().isClusterHot()).isFalse();
    assertThat(prefixSeen.get().isHot()).isFalse();
    assertThat(prefixSeen.get().policy().prewarm()).isEqualTo(HeatTrigger.LOCAL);

    List<Boolean> armed = new ArrayList<>();
    SyncPolicy observer = new SyncPolicy() {
      @Override
      public Admission admit(Context ctx) {
        armed.add(ctx.isKeepWarmArmed());
        return Admission.SKIP;
      }
    };
    context.apply(invalidate(11L), observer);
    context.apply(new Batch.Clear(List.of(new SyncEvent("users:", SyncType.INVALIDATE_PREFIX, 12L, 2L))), observer);
    context.apply(new Batch.Clear(List.of(new SyncEvent(null, SyncType.INVALIDATE_ALL, 13L, 3L))), observer);
    assertThat(armed).containsExactly(true, false, false);
  }

  @Test
  void clearForwardedTwiceInOneBatchIsAdmittedOnce() {
    resident("old");
    AtomicInteger admits = new AtomicInteger();
    AtomicInteger clears = new AtomicInteger();
    SyncPolicy policy = new SyncPolicy() {
      @Override
      public Admission admit(Context ctx) {
        admits.incrementAndGet();
        return Admission.PROCEED;
      }
    };
    SyncContext context = clearContext(new ArrayList<>(), clears);
    SyncEvent clear = new SyncEvent(null, SyncType.INVALIDATE_ALL, 100L, 0L);

    context.apply(new Batch.Clear(List.of(clear, clear)), policy);

    assertThat(admits).hasValue(1);
    assertThat(clears).hasValue(1);
    assertThat(skips).containsExactly(SkipReason.INVALIDATION_TOMBSTONE);
    assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
  }

  @Test
  void clearRunSubsumedByWiderPrefixReportsCoveringStampWithoutRegressingToFullClear() {
    List<SyncEvent> cleared = new ArrayList<>();
    SyncContext context = clearContext(cleared, new AtomicInteger());

    context.apply(
      new Batch.Clear(
        List.of(
          new SyncEvent(null, SyncType.INVALIDATE_ALL, 5L, 1L),
          new SyncEvent("users:vip:", SyncType.INVALIDATE_PREFIX, 9L, 2L),
          new SyncEvent("users:", SyncType.INVALIDATE_PREFIX, 10L, 3L)
        )
      ),
      new SyncPolicy() {}
    );

    assertThat(skips).isEmpty();
    assertThat(cleared).extracting(SyncEvent::version).containsExactly(5L, 10L, 10L);
  }

  @Test
  void clearRunWithConcurrentlyCoveredPrefixSkipsThatPrefix() {
    List<SyncEvent> cleared = new ArrayList<>();
    SyncContext context = clearContext(cleared, new AtomicInteger());
    SyncPolicy racingPolicy = new SyncPolicy() {
      @Override
      public Admission admit(Context ctx) {
        if (ctx.event().type() == SyncType.INVALIDATE_PREFIX) {
          lifecycle.recordPrefixClear("users:", 12L);
        }
        return Admission.PROCEED;
      }
    };

    context.apply(
      new Batch.Clear(
        List.of(
          new SyncEvent(null, SyncType.INVALIDATE_ALL, 5L, 1L),
          new SyncEvent("users:", SyncType.INVALIDATE_PREFIX, 10L, 2L)
        )
      ),
      racingPolicy
    );

    assertThat(cleared).extracting(SyncEvent::type).containsExactly(SyncType.INVALIDATE_ALL);
    assertThat(cleared).extracting(SyncEvent::version).containsExactly(5L);
    assertThat(skips).containsExactly(SkipReason.INVALIDATION_TOMBSTONE);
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

  private static SyncPolicy capturePolicy(AtomicReference<SyncPolicy.Context> target) {
    return new SyncPolicy() {
      @Override
      public Admission admit(Context ctx) {
        target.set(ctx);
        return Admission.PROCEED;
      }
    };
  }

  private SyncContext context(Executor refreshExecutor) {
    return context(refreshExecutor, null);
  }

  private SyncContext context(Executor refreshExecutor, WarmScheduler scheduler) {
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
      null,
      Runnable::run,
      refreshExecutor,
      new BackgroundReloader(Runnable::run, Runnable::run, 30_000L, null),
      null,
      null,
      fixture.heatView(),
      scheduler,
      policies
    );
  }

  private SyncContext clearContext(List<SyncEvent> cleared, AtomicInteger clears) {
    SyncListener hook = new SyncListener() {
      @Override
      public void afterClear(List<SyncEvent> events, int affectedEntries) {
        clears.incrementAndGet();
        cleared.addAll(events);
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
      null,
      Runnable::run,
      Runnable::run,
      new BackgroundReloader(Runnable::run, Runnable::run, 30_000L, null),
      null,
      null,
      fixture.heatView(),
      null,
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
