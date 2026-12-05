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
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Pins the soft-to-hard hand-off: a renewal reuses an in-flight soft load, and a soft settlement
 * that already claimed the ticket completes the renewal's future only after its write-back, so the
 * caller reschedules from the settled entry.
 */
class DefaultBackgroundRefresherTest {

  private static final String KEY = "users\u0000[J:42]";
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
    assertThat(gated.getRefreshLimiter().availablePermits()).isEqualTo(1);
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
    assertThat(refresher.getRefreshLimiter().availablePermits()).isEqualTo(1);
    assertThat(submitted).isEmpty();
  }

  @Test
  void renewHard_shouldReportTheLoaderFailureUnwrapped() {
    var renewal = refresher.renewHard(KEY, () -> {
      throw new IllegalStateException("boom");
    }, ACCEPT_ALL);
    Runnable task = submitted.poll();
    assertThat(task).isNotNull();
    task.run();

    BackgroundRefresher.RenewOutcome outcome = renewal.join();
    assertThat(outcome).isInstanceOf(BackgroundRefresher.RenewOutcome.Failed.class);
    assertThat(((BackgroundRefresher.RenewOutcome.Failed) outcome).cause())
      .isInstanceOf(IllegalStateException.class)
      .hasMessage("boom");
    assertThat(refresher.getRefreshLimiter().availablePermits()).isEqualTo(1);
  }

  /**
   * A peer REFRESH that degraded to a soft close leaves the resident in place while recording a
   * tombstone <em>above</em> the resident's own version. A version comparison made the retry-window
   * close a no-op forever: the soft deadline stayed in the past, every read launched another soft
   * refresh, and every one of them hit the failing source again. Identity settles it — the ticket
   * still owns the exact entry, so the window closes.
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
    assertThat(refresher.getRefreshLimiter().availablePermits()).isEqualTo(1);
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
    assertThat(gated.getRefreshLimiter().availablePermits()).isEqualTo(1);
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
    assertThat(gated.getRefreshLimiter().availablePermits()).isEqualTo(1);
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
