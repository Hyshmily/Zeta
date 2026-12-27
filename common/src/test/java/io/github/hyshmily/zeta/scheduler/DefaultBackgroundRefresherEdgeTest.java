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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.VersionedValue;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.BiPredicate;
import java.util.function.Predicate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Edge-case tests for {@link DefaultBackgroundRefresher} dispatch failures, rejection, and shard limits. */
@ZetaContractTest
class DefaultBackgroundRefresherEdgeTest {

  private static final BiPredicate<String, Object> ACCEPT_ALL_BATCH = (key, value) -> true;
  private static final Predicate<Object> ACCEPT_ALL = value -> true;

  private Cache<String, CacheEntry> cache;
  private EntryLifecycle lifecycle;
  private TtlPolicy ttlPolicy;

  @BeforeEach
  void setUp(VirtualClock clock) {
    ZetaCacheProperties props = new ZetaCacheProperties();
    cache = Caffeine.newBuilder().build();
    lifecycle = new EntryLifecycle(cache, props);
    ttlPolicy = new TtlPolicy(props);
    cache.put("k1", liveEntry("v1", 1L));
    cache.put("k2", liveEntry("v2", 1L));
  }

  private CacheEntry liveEntry(Object value, long version) {
    return CacheEntry.create(
      value,
      version,
      60_000L,
      ttlPolicy.hardExpireAt(60_000L),
      30_000L,
      ttlPolicy.softExpireAt(30_000L)
    );
  }

  private DefaultBackgroundRefresher refresherWith(Executor executor, int maxPermits) {
    BackgroundReloader reloader = new BackgroundReloader(executor, Runnable::run, 5_000L, null);
    return new DefaultBackgroundRefresher(cache, reloader, lifecycle, maxPermits);
  }

  @Test
  void rejectedSingleTicketReturnsSkippedForHardAndSwallowsForSoftWhileReleasingPermit() {
    Executor reject = command -> {
      throw new RejectedExecutionException("pool full");
    };
    DefaultBackgroundRefresher refresher = refresherWith(reject, 1);

    refresher.triggerBackgroundRefresh("k1", () -> new VersionedValue("next", 2L), ACCEPT_ALL);
    assertThat(refresher.availablePermits()).isEqualTo(1);
    assertThat(refresher.isRefreshing("k1")).isFalse();

    CompletableFuture<BackgroundRefresher.RenewOutcome> hard = refresher.renewHard(
      "k1",
      () -> new VersionedValue("next", 2L),
      ACCEPT_ALL
    );
    assertThat(hard.join()).isEqualTo(BackgroundRefresher.RenewOutcome.Skipped.EXECUTOR_REJECTED);
    assertThat(refresher.availablePermits()).isEqualTo(1);
    assertThat(refresher.isRefreshing("k1")).isFalse();
  }

  @Test
  void runtimeAndErrorDispatchFailuresCleanReservationsAndPropagateProperly() {
    Executor boom = command -> {
      throw new IllegalStateException("submit boom");
    };
    DefaultBackgroundRefresher runtimeRefresher = refresherWith(boom, 1);

    assertThatThrownBy(() ->
      runtimeRefresher.triggerBackgroundRefresh("k1", () -> new VersionedValue("next", 2L), ACCEPT_ALL)
    ).isInstanceOf(IllegalStateException.class);
    assertThat(runtimeRefresher.availablePermits()).isEqualTo(1);

    CompletableFuture<BackgroundRefresher.RenewOutcome> hard = runtimeRefresher.renewHard(
      "k1",
      () -> new VersionedValue("next", 2L),
      ACCEPT_ALL
    );
    assertThat(hard.join()).isInstanceOf(BackgroundRefresher.RenewOutcome.Failed.class);
    assertThat(runtimeRefresher.availablePermits()).isEqualTo(1);

    Executor fatal = command -> {
      throw new AssertionError("fatal dispatch");
    };
    DefaultBackgroundRefresher errorRefresher = refresherWith(fatal, 1);
    assertThatThrownBy(() ->
      errorRefresher.renewHard("k1", () -> new VersionedValue("next", 2L), ACCEPT_ALL)
    ).isInstanceOf(AssertionError.class);
    assertThat(errorRefresher.availablePermits()).isEqualTo(1);
    assertThat(errorRefresher.isRefreshing("k1")).isFalse();
  }

  @Test
  void batchShardHandlesEmptyInputRejectedDispatchLimiterExhaustionAndSettlementFailure() {
    DefaultBackgroundRefresher rejectRefresher = refresherWith(
      command -> {
        throw new RejectedExecutionException("full");
      },
      1
    );
    rejectRefresher.triggerBackgroundRefreshBatch(Set.of(), keys -> Map.of(), ACCEPT_ALL_BATCH);
    assertThat(rejectRefresher.renewHardBatch(Set.of(), keys -> Map.of(), ACCEPT_ALL_BATCH)).isEmpty();

    Set<String> keys = new LinkedHashSet<>();
    keys.add("k1");
    keys.add("k2");
    keys.add("absent");
    Map<String, CompletableFuture<BackgroundRefresher.RenewOutcome>> rejected = rejectRefresher.renewHardBatch(
      keys,
      batch -> Map.of(),
      ACCEPT_ALL_BATCH
    );
    assertThat(rejected.get("k1").join()).isEqualTo(BackgroundRefresher.RenewOutcome.Skipped.EXECUTOR_REJECTED);
    assertThat(rejected.get("k2").join()).isEqualTo(BackgroundRefresher.RenewOutcome.Skipped.EXECUTOR_REJECTED);
    assertThat(rejected.get("absent").join()).isEqualTo(BackgroundRefresher.RenewOutcome.Skipped.ABSENT_OR_EXPIRED);
    assertThat(rejectRefresher.availablePermits()).isEqualTo(1);

    rejectRefresher.triggerBackgroundRefreshBatch(keys, batch -> Map.of(), ACCEPT_ALL_BATCH);
    assertThat(rejectRefresher.availablePermits()).isEqualTo(1);

    DefaultBackgroundRefresher limited = refresherWith(Runnable::run, 1);
    assertThat(limited.tryAcquirePermit()).isTrue();
    Map<String, CompletableFuture<BackgroundRefresher.RenewOutcome>> skipped = limited.renewHardBatch(
      keys,
      batch -> Map.of(),
      ACCEPT_ALL_BATCH
    );
    assertThat(skipped.get("k1").join()).isEqualTo(BackgroundRefresher.RenewOutcome.Skipped.LIMITER);
    assertThat(skipped.get("k2").join()).isEqualTo(BackgroundRefresher.RenewOutcome.Skipped.LIMITER);
    assertThat(skipped.get("absent").join()).isEqualTo(BackgroundRefresher.RenewOutcome.Skipped.ABSENT_OR_EXPIRED);
    limited.triggerBackgroundRefreshBatch(keys, batch -> Map.of(), ACCEPT_ALL_BATCH);
    limited.releasePermit();

    Map<String, CompletableFuture<BackgroundRefresher.RenewOutcome>> batchFailed = limited.renewHardBatch(
      Set.of("k1", "k2"),
      batch -> {
        throw new IllegalStateException("source down");
      },
      ACCEPT_ALL_BATCH
    );
    assertThat(batchFailed.get("k1").join()).isInstanceOf(BackgroundRefresher.RenewOutcome.Failed.class);
    assertThat(batchFailed.get("k2").join()).isInstanceOf(BackgroundRefresher.RenewOutcome.Failed.class);
    assertThat(limited.availablePermits()).isEqualTo(1);
  }
}
