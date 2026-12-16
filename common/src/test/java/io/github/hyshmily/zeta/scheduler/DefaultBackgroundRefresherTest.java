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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.EntryDraft;
import io.github.hyshmily.zeta.cache.cachesupport.raw.VersionedValue;
import io.github.hyshmily.zeta.policy.DefaultWarmRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.WarmRegistry;
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Pins the soft-to-hard hand-off: a renewal reuses an in-flight soft load, and a soft settlement
 * that already claimed the ticket completes the renewal's future only after its write-back, so the
 * caller reschedules from the settled entry.
 */
class DefaultBackgroundRefresherTest {

  private static final String KEY = "users:42";
  private static final java.util.function.Predicate<Object> ACCEPT_ALL = value -> true;

  private Cache<String, CacheEntry> cache;
  private Queue<Runnable> submitted;
  private TtlPolicy ttlPolicy;
  private EntryLifecycle lifecycle;
  private DefaultBackgroundRefresher refresher;

  @BeforeEach
  void setUp() {
    TimeSource.start();
    cache = Caffeine.newBuilder().build();
    ZetaProperties properties = new ZetaProperties();
    ttlPolicy = new TtlPolicy(properties);
    submitted = new ConcurrentLinkedQueue<>();
    lifecycle = new EntryLifecycle(cache, properties);
    refresher = new DefaultBackgroundRefresher(
      cache,
      inlineReloader(submitted::add, properties.getRefreshTimeoutMs()),
      lifecycle,
      1
    );
    cache.put(KEY, EntryDraft.blank(ttlPolicy).value("old").version(1L).ttl(60_000L, 30_000L).build());
  }

  /** A reloader whose loads the test runs by hand: one queue entry per submitted load. */
  private static BackgroundReloader inlineReloader(Executor executor, long timeoutMs) {
    return new BackgroundReloader(executor, Runnable::run, timeoutMs, null);
  }

  @Test
  void renewHard_shouldUpgradeAnInFlightSoftRefresh() {
    refresher.triggerBackgroundRefresh(KEY, () -> new VersionedValue("fresh", 2L), ACCEPT_ALL, 30_000L);

    var renewal = refresher.renewHard(KEY, () -> new VersionedValue("hard", 3L), ACCEPT_ALL);
    runSubmitted();

    assertThat(renewal.join()).isInstanceOf(BackgroundRefresher.RenewOutcome.Applied.class);
    assertThat(cache.getIfPresent(KEY).getDataVersion()).isEqualTo(2L);
  }

  @Test
  void renewHard_shouldWaitForATicketAlreadySettlingSoft() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicBoolean blockOnce = new AtomicBoolean(true);
    EntryLifecycle gate = blockingLifecycle(entered, release, blockOnce);
    DefaultBackgroundRefresher gated = new DefaultBackgroundRefresher(
      cache,
      inlineReloader(submitted::add, 30_000L),
      gate,
      1
    );
    long hardExpireAtMs = cache.getIfPresent(KEY).getHardExpireAtMs();

    gated.triggerBackgroundRefresh(KEY, () -> new VersionedValue("fresh", 2L), ACCEPT_ALL, 30_000L);
    Runnable task = submitted.poll();
    Thread soft = new Thread(task);
    soft.start();
    assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();

    var renewal = gated.renewHard(KEY, () -> new VersionedValue("hard", 3L), ACCEPT_ALL);

    // The soft settlement owns the ticket; the renewal's future must not complete before that
    // write-back lands, or its caller would reschedule from the pre-refresh entry.
    assertThat(renewal.isDone()).isFalse();
    release.countDown();
    soft.join();

    assertThat(renewal.join()).isSameAs(BackgroundRefresher.RenewOutcome.Skipped.SOFT_REFRESH);
    assertThat(cache.getIfPresent(KEY).getDataVersion()).isEqualTo(2L);
    assertThat(cache.getIfPresent(KEY).getHardExpireAtMs()).isEqualTo(hardExpireAtMs);
    assertThat(gated.availablePermits()).isEqualTo(1);
  }

  @Test
  void renewHard_shouldApplyWhenTheResidentExpiresDuringTheLoad() throws Exception {
    long deadline = TimeSource.monotonicMillis() + 20L;
    cache.put(
      KEY,
      EntryDraft.blank(ttlPolicy).value("old").version(1L).ttl(60_000L, 30_000L).hardExpiryAt(deadline).build()
    );

    var renewal = refresher.renewHard(KEY, () -> new VersionedValue("fresh", 1L), ACCEPT_ALL);
    Runnable task = submitted.poll();
    assertThat(task).isNotNull();
    // The source outlives the deadline, exactly when the renewal is the last line of defence.
    sleepPast(deadline);
    task.run();

    assertThat(renewal.join()).isInstanceOf(BackgroundRefresher.RenewOutcome.Applied.class);
    CacheEntry resident = cache.getIfPresent(KEY);
    assertThat(resident.getValue()).isEqualTo("fresh");
    assertThat(resident.getHardExpireAtMs()).isGreaterThan(deadline);
  }

  @Test
  void softRefresh_shouldNotWritePastTheHardDeadline() throws Exception {
    long deadline = TimeSource.monotonicMillis() + 20L;
    cache.put(
      KEY,
      EntryDraft.blank(ttlPolicy).value("old").version(1L).ttl(60_000L, 30_000L).hardExpiryAt(deadline).build()
    );

    refresher.triggerBackgroundRefresh(KEY, () -> new VersionedValue("fresh", 1L), ACCEPT_ALL, 30_000L);
    Runnable task = submitted.poll();
    assertThat(task).isNotNull();
    sleepPast(deadline);
    task.run();

    CacheEntry resident = cache.getIfPresent(KEY);
    assertThat(resident.getValue()).isEqualTo("old");
    assertThat(resident.getHardExpireAtMs()).isEqualTo(deadline);
  }

  @Test
  void softRefresh_shouldNotRebuildAnEvictedResident() {
    refresher.triggerBackgroundRefresh(KEY, () -> new VersionedValue("fresh", 2L), ACCEPT_ALL, 30_000L);
    Runnable task = submitted.poll();
    assertThat(task).isNotNull();

    cache.invalidate(KEY);
    task.run();

    assertThat(cache.getIfPresent(KEY)).isNull();
  }

  @Test
  void renewHard_shouldNotSpendAPermitOnAnAbsentResident() {
    cache.invalidate(KEY);

    var renewal = refresher.renewHard(KEY, () -> new VersionedValue("fresh", 1L), ACCEPT_ALL);

    assertThat(renewal.join()).isSameAs(BackgroundRefresher.RenewOutcome.Skipped.ABSENT_OR_EXPIRED);
    assertThat(refresher.availablePermits()).isEqualTo(1);
    assertThat(submitted).isEmpty();
  }

  @Test
  void renewHard_shouldReportTheLoaderFailureUnwrapped() {
    var renewal = refresher.renewHard(
      KEY,
      () -> {
        throw new IllegalStateException("boom");
      },
      ACCEPT_ALL
    );
    Runnable task = submitted.poll();
    assertThat(task).isNotNull();
    task.run();

    BackgroundRefresher.RenewOutcome outcome = renewal.join();
    assertThat(outcome).isInstanceOf(BackgroundRefresher.RenewOutcome.Failed.class);
    assertThat(((BackgroundRefresher.RenewOutcome.Failed) outcome).cause())
      .isInstanceOf(IllegalStateException.class)
      .hasMessage("boom");
    assertThat(refresher.availablePermits()).isEqualTo(1);
  }

  /**
   * Entry identity settles retry-window closure even when an invalidation tombstone sits above the
   * resident's version (e.g. a peer REFRESH soft-close): as long as the exact sampled entry is
   * still resident, a failed soft refresh closes its retry window to the hard deadline.
   */
  @Test
  void aFailedSoftRefresh_shouldCloseTheRetryWindowUnderAHigherTombstone() {
    lifecycle.recordInvalidation(KEY, 20L);

    refresher.triggerBackgroundRefresh(
      KEY,
      () -> {
        throw new IllegalStateException("source down");
      },
      ACCEPT_ALL,
      30_000L
    );
    runSubmitted();

    CacheEntry resident = cache.getIfPresent(KEY);
    assertThat(resident.getValue()).isEqualTo("old");
    assertThat(resident.getSoftExpireAtMs()).isEqualTo(resident.getHardExpireAtMs());
    assertThat(refresher.availablePermits()).isEqualTo(1);
  }

  /**
   * The ticket is bound to the entry it sampled. A write that replaced that entry while the load was
   * in flight owns the key now, and this ticket must not shorten its windows.
   */
  @Test
  void aFailedSoftRefresh_shouldLeaveAReplacedResidentAlone() {
    refresher.triggerBackgroundRefresh(
      KEY,
      () -> {
        throw new IllegalStateException("source down");
      },
      ACCEPT_ALL,
      30_000L
    );
    Runnable task = submitted.poll();
    assertThat(task).isNotNull();

    cache.put(KEY, EntryDraft.blank(ttlPolicy).value("newer").version(9L).ttl(60_000L, 30_000L).build());
    CacheEntry replacement = cache.getIfPresent(KEY);
    task.run();

    assertThat(cache.getIfPresent(KEY)).isSameAs(replacement);
    assertThat(cache.getIfPresent(KEY).getValue()).isEqualTo("newer");
  }

  /**
   * A breaker that denied the load never reached the source, so it is a skip rather than a loss, and
   * the ticket must still retire so the key's reservation is free.
   */
  @Test
  void aBreakerDeniedRefresh_shouldReportSkippedAndRetireTheTicket() {
    BackgroundReloader guarded = new BackgroundReloader(submitted::add, Runnable::run, 30_000L, denyAllBreakers());
    DefaultBackgroundRefresher gated = new DefaultBackgroundRefresher(cache, guarded, lifecycle, 1);

    var renewal = gated.renewHard(KEY, () -> new VersionedValue("fresh", 2L), ACCEPT_ALL);

    assertThat(renewal.join()).isSameAs(BackgroundRefresher.RenewOutcome.Skipped.BREAKER_OPEN);
    assertThat(submitted).isEmpty();
    assertThat(gated.availablePermits()).isEqualTo(1);
  }

  /**
   * Production L1 expiry is aligned with {@code hardExpireAtMs}: Caffeine drops the resident exactly
   * when the ticket's own deadline passes, so a renewal whose load crosses that deadline enters the
   * write-back with {@code entry == null} — not with the logically expired entry the un-expiring test
   * cache shows. The renewal must still apply, because re-arming both windows is what it exists for;
   * dropping the loaded value also stops the keep-warm chain, which reschedules from the settled
   * resident and finds nothing.
   */
  @Test
  void renewHard_shouldApplyWhenTheLoadCrossesThePhysicalExpiry() throws Exception {
    Cache<String, CacheEntry> expiring = Caffeine.newBuilder()
      .expireAfter(
        new com.github.benmanes.caffeine.cache.Expiry<String, CacheEntry>() {
          @Override
          public long expireAfterCreate(String key, CacheEntry value, long currentTime) {
            return remainingHardTtlNanos(value);
          }

          @Override
          public long expireAfterUpdate(String key, CacheEntry value, long currentTime, long currentDuration) {
            return remainingHardTtlNanos(value);
          }

          @Override
          public long expireAfterRead(String key, CacheEntry value, long currentTime, long currentDuration) {
            return currentDuration;
          }
        }
      )
      .build();
    ZetaProperties properties = new ZetaProperties();
    DefaultBackgroundRefresher gated = new DefaultBackgroundRefresher(
      expiring,
      inlineReloader(submitted::add, properties.getRefreshTimeoutMs()),
      new EntryLifecycle(expiring, properties),
      1
    );
    long deadline = TimeSource.monotonicMillis() + 20L;
    expiring.put(
      KEY,
      EntryDraft.blank(ttlPolicy).value("old").version(1L).ttl(60_000L, 30_000L).hardExpiryAt(deadline).build()
    );

    var renewal = gated.renewHard(KEY, () -> new VersionedValue("fresh", 2L), ACCEPT_ALL);
    Runnable task = submitted.poll();
    assertThat(task).isNotNull();

    sleepPast(deadline);
    assertThat(expiring.getIfPresent(KEY)).as("the hard deadline physically evicted the resident").isNull();
    task.run();

    assertThat(renewal.join()).isInstanceOf(BackgroundRefresher.RenewOutcome.Applied.class);
    CacheEntry resident = expiring.getIfPresent(KEY);
    assertThat(resident).isNotNull();
    assertThat(resident.getValue()).isEqualTo("fresh");
    assertThat(resident.getHardExpireAtMs()).isGreaterThan(deadline);
    assertThat(gated.availablePermits()).isEqualTo(1);
  }

  /**
   * A resident removed for capacity, not by expiry, is not rebuilt: the ticket's snapshot is still
   * hard-valid, which is exactly how the restore path tells the two apart.
   */
  @Test
  void renewHard_shouldNotRebuildAnEvictedResident() {
    var renewal = refresher.renewHard(KEY, () -> new VersionedValue("fresh", 2L), ACCEPT_ALL);
    Runnable task = submitted.poll();
    assertThat(task).isNotNull();

    cache.invalidate(KEY);
    task.run();

    assertThat(renewal.join()).isSameAs(BackgroundRefresher.RenewOutcome.Skipped.ABSENT_OR_EXPIRED);
    assertThat(cache.getIfPresent(KEY)).isNull();
  }

  @Test
  void triggerBackgroundRefreshBatch_batchesAllKeysInOneShardBehindOnePermit() {
    String k1 = "users:1";
    String k2 = "users:2";
    cache.put(k1, EntryDraft.blank(ttlPolicy).value("old1").version(1L).ttl(60_000L, 30_000L).build());
    cache.put(k2, EntryDraft.blank(ttlPolicy).value("old2").version(1L).ttl(60_000L, 30_000L).build());
    AtomicInteger calls = new AtomicInteger();

    Map<String, Long> softTtls = new LinkedHashMap<>();
    softTtls.put(k1, 30_000L);
    softTtls.put(k2, 30_000L);
    refresher.triggerBackgroundRefreshBatch(
      softTtls,
      keys -> {
        calls.incrementAndGet();
        return Map.of(k1, new VersionedValue("fresh1", 2L), k2, new VersionedValue("fresh2", 2L));
      },
      (k, v) -> true
    );

    assertThat(submitted).as("one shard produces one background task, not N").hasSize(1);
    assertThat(refresher.availablePermits()).as("one shard spends one permit").isZero();
    assertThat(refresher.isRefreshing(k1)).isTrue();
    assertThat(refresher.isRefreshing(k2)).isTrue();

    runSubmitted();

    assertThat(calls).hasValue(1);
    assertThat(cache.getIfPresent(k1).getValue()).isEqualTo("fresh1");
    assertThat(cache.getIfPresent(k2).getValue()).isEqualTo("fresh2");
    assertThat(refresher.availablePermits()).isEqualTo(1);
    assertThat(refresher.isRefreshing(k1)).isFalse();
    assertThat(refresher.isRefreshing(k2)).isFalse();
  }

  @Test
  void triggerBackgroundRefreshBatch_isolatesShardFailuresAndClosesRetryWindows() {
    ZetaProperties properties = new ZetaProperties();
    KeyPolicyRegistry policies = new KeyPolicyRegistry(properties);
    DefaultWarmRegistry warm = DefaultWarmRegistry.create(policies);
    warm.pattern("users:*", WarmRegistry.KeyRegistration::disableWarm);
    warm.pattern("orders:*", WarmRegistry.KeyRegistration::disableWarm);
    policies.validateAndFreeze();
    CircuitBreakerRegistry sharded = new CircuitBreakerRegistry(properties.getCircuitBreaker(), 100, policies);
    DefaultBackgroundRefresher shardedRefresher = new DefaultBackgroundRefresher(
      cache,
      new BackgroundReloader(submitted::add, Runnable::run, properties.getRefreshTimeoutMs(), sharded),
      lifecycle,
      2
    );

    cache.put("users:1", EntryDraft.blank(ttlPolicy).value("u1").version(1L).ttl(60_000L, 30_000L).build());
    cache.put("users:2", EntryDraft.blank(ttlPolicy).value("u2").version(1L).ttl(60_000L, 30_000L).build());
    cache.put("orders:1", EntryDraft.blank(ttlPolicy).value("o1").version(1L).ttl(60_000L, 30_000L).build());

    Map<String, Long> softTtls = new LinkedHashMap<>();
    softTtls.put("users:1", 30_000L);
    softTtls.put("users:2", 30_000L);
    softTtls.put("orders:1", 30_000L);
    shardedRefresher.triggerBackgroundRefreshBatch(
      softTtls,
      keys -> {
        if (keys.iterator().next().startsWith("users:")) {
          throw new IllegalStateException("users down");
        }
        return Map.of("orders:1", new VersionedValue("o1-fresh", 2L));
      },
      (k, v) -> true
    );

    assertThat(submitted).hasSize(2);
    while (!submitted.isEmpty()) {
      submitted.poll().run();
    }

    assertThat(cache.getIfPresent("orders:1").getValue()).isEqualTo("o1-fresh");
    assertThat(cache.getIfPresent("users:1").getSoftExpireAtMs()).isEqualTo(
      cache.getIfPresent("users:1").getHardExpireAtMs()
    );
    assertThat(cache.getIfPresent("users:2").getSoftExpireAtMs()).isEqualTo(
      cache.getIfPresent("users:2").getHardExpireAtMs()
    );
    assertThat(shardedRefresher.availablePermits()).isEqualTo(2);
  }

  @Test
  void triggerBackgroundRefreshBatch_supportsPerKeyRenewHardUpgradeAndSuperseded() {
    String k1 = "users:1";
    String k2 = "users:2";
    long oldHardDeadline = TimeSource.monotonicMillis() + 1_000L;
    cache.put(
      k1,
      EntryDraft.blank(ttlPolicy).value("old1").version(1L).ttl(60_000L, 30_000L).hardExpiryAt(oldHardDeadline).build()
    );
    cache.put(k2, EntryDraft.blank(ttlPolicy).value("old2").version(1L).ttl(60_000L, 30_000L).build());

    Map<String, Long> softTtls = new LinkedHashMap<>();
    softTtls.put(k1, 30_000L);
    softTtls.put(k2, 30_000L);
    refresher.triggerBackgroundRefreshBatch(
      softTtls,
      keys -> Map.of(k1, new VersionedValue("fresh1", 2L), k2, new VersionedValue("fresh2", 2L)),
      (k, v) -> true
    );

    var renewal = refresher.renewHard(k1, () -> new VersionedValue("unused", 9L), ACCEPT_ALL);
    refresher.markSuperseded(k2);
    cache.put(k2, EntryDraft.blank(ttlPolicy).value("newer2").version(5L).ttl(60_000L, 30_000L).build());

    runSubmitted();

    assertThat(renewal.join()).isInstanceOf(BackgroundRefresher.RenewOutcome.Applied.class);
    assertThat(cache.getIfPresent(k1).getValue()).isEqualTo("fresh1");
    assertThat(cache.getIfPresent(k1).getHardExpireAtMs()).isGreaterThan(oldHardDeadline);
    assertThat(cache.getIfPresent(k2).getValue()).isEqualTo("newer2");
    assertThat(refresher.availablePermits()).isEqualTo(1);
  }

  @Test
  void triggerBackgroundRefreshBatch_openBreakerClosesRetryWindowsAndReleasesPermit() {
    BackgroundReloader guarded = new BackgroundReloader(submitted::add, Runnable::run, 30_000L, denyAllBreakers());
    DefaultBackgroundRefresher gated = new DefaultBackgroundRefresher(cache, guarded, lifecycle, 1);
    String k2 = "users:other";
    cache.put(k2, EntryDraft.blank(ttlPolicy).value("old2").version(1L).ttl(60_000L, 30_000L).build());

    Map<String, Long> softTtls = new LinkedHashMap<>();
    softTtls.put(KEY, 30_000L);
    softTtls.put(k2, 30_000L);
    gated.triggerBackgroundRefreshBatch(softTtls, keys -> Map.of(), (k, v) -> true);

    assertThat(submitted).isEmpty();
    assertThat(cache.getIfPresent(KEY).getSoftExpireAtMs()).isEqualTo(cache.getIfPresent(KEY).getHardExpireAtMs());
    assertThat(cache.getIfPresent(k2).getSoftExpireAtMs()).isEqualTo(cache.getIfPresent(k2).getHardExpireAtMs());
    assertThat(gated.availablePermits()).isEqualTo(1);
  }

  @Test
  void triggerBackgroundRefreshBatch_executorRejectionRetiresAllTicketsAndReleasesPermit() {
    BackgroundReloader rejecting = new BackgroundReloader(
      task -> {
        throw new RejectedExecutionException("saturated");
      },
      Runnable::run,
      30_000L,
      null
    );
    DefaultBackgroundRefresher saturated = new DefaultBackgroundRefresher(cache, rejecting, lifecycle, 1);
    String k2 = "users:other";
    cache.put(k2, EntryDraft.blank(ttlPolicy).value("old2").version(1L).ttl(60_000L, 30_000L).build());

    Map<String, Long> softTtls = new LinkedHashMap<>();
    softTtls.put(KEY, 30_000L);
    softTtls.put(k2, 30_000L);
    saturated.triggerBackgroundRefreshBatch(softTtls, keys -> Map.of(), (k, v) -> true);

    assertThat(saturated.isRefreshing(KEY)).isFalse();
    assertThat(saturated.isRefreshing(k2)).isFalse();
    assertThat(saturated.availablePermits()).isEqualTo(1);
  }

  @Test
  void triggerBackgroundRefreshBatch_handlesPartialEmptyAndDeclinedValuesWithoutLeakingPermit() {
    String appliedKey = "users:applied";
    String emptyKey = "users:empty";
    String declinedKey = "users:declined";
    cache.put(appliedKey, EntryDraft.blank(ttlPolicy).value("old-a").version(1L).ttl(60_000L, 30_000L).build());
    cache.put(emptyKey, EntryDraft.blank(ttlPolicy).value("old-e").version(1L).ttl(60_000L, 30_000L).build());
    cache.put(declinedKey, EntryDraft.blank(ttlPolicy).value("old-d").version(1L).ttl(60_000L, 30_000L).build());

    Map<String, Long> softTtls = new LinkedHashMap<>();
    softTtls.put(appliedKey, 30_000L);
    softTtls.put(emptyKey, 30_000L);
    softTtls.put(declinedKey, 30_000L);
    refresher.triggerBackgroundRefreshBatch(
      softTtls,
      keys -> Map.of(appliedKey, new VersionedValue("fresh-a", 2L), declinedKey, new VersionedValue("bad", 2L)),
      (k, v) -> !declinedKey.equals(k)
    );

    runSubmitted();

    assertThat(cache.getIfPresent(appliedKey).getValue()).isEqualTo("fresh-a");
    assertThat(cache.getIfPresent(emptyKey).getValue()).isEqualTo("old-e");
    assertThat(cache.getIfPresent(emptyKey).getSoftExpireAtMs()).isEqualTo(
      cache.getIfPresent(emptyKey).getHardExpireAtMs()
    );
    assertThat(cache.getIfPresent(declinedKey).getValue()).isEqualTo("old-d");
    assertThat(cache.getIfPresent(declinedKey).getSoftExpireAtMs()).isEqualTo(
      cache.getIfPresent(declinedKey).getHardExpireAtMs()
    );
    assertThat(refresher.isRefreshing(appliedKey)).isFalse();
    assertThat(refresher.isRefreshing(emptyKey)).isFalse();
    assertThat(refresher.isRefreshing(declinedKey)).isFalse();
    assertThat(refresher.availablePermits()).isEqualTo(1);
  }

  /** Mirrors the production {@code Expiry}: the remaining duration on the monotonic clock axis. */
  private static long remainingHardTtlNanos(CacheEntry entry) {
    long hardExpireAtMs = entry.getHardExpireAtMs();
    if (hardExpireAtMs == Long.MAX_VALUE) {
      return Long.MAX_VALUE;
    }
    return TimeUnit.MILLISECONDS.toNanos(Math.max(1, hardExpireAtMs - TimeSource.monotonicMillis()));
  }

  /** A registry whose every shard denies admission, i.e. an open breaker. */
  private static CircuitBreakerRegistry denyAllBreakers() {
    CircuitBreaker open = mock(CircuitBreaker.class);
    when(open.tryAcquireStamp()).thenReturn(CircuitBreaker.STAMP_REJECTED);
    CircuitBreakerRegistry registry = mock(CircuitBreakerRegistry.class);
    when(registry.breakerFor(anyString())).thenReturn(open);
    when(registry.shardOf(anyString())).thenReturn(CircuitBreakerRegistry.DEFAULT_BUCKET);
    when(registry.breakerForShard(anyString())).thenReturn(open);
    return registry;
  }

  /** Sleeps until the monotonic deadline has passed, plus a small scheduling margin. */
  private static void sleepPast(long deadlineMonoMs) throws InterruptedException {
    long waitMs = deadlineMonoMs - TimeSource.monotonicMillis() + 5L;
    if (waitMs > 0L) {
      Thread.sleep(waitMs);
    }
  }

  /** A lifecycle that blocks the first staleness check, so a write can be observed mid-freeze. */
  private EntryLifecycle blockingLifecycle(CountDownLatch entered, CountDownLatch release, AtomicBoolean blockOnce) {
    return new EntryLifecycle(cache, new ZetaProperties()) {
      @Override
      public boolean staleAgainstInvalidation(String key, long version) {
        if (blockOnce.compareAndSet(true, false)) {
          entered.countDown();
          try {
            release.await(5, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
        return super.staleAgainstInvalidation(key, version);
      }
    };
  }

  private void runSubmitted() {
    Runnable task = submitted.poll();
    assertThat(task).isNotNull();
    task.run();
  }
}
