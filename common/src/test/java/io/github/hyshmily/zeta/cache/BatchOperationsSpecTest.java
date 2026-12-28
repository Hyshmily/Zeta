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
package io.github.hyshmily.zeta.cache;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.BatchCacheLoader;
import io.github.hyshmily.zeta.ZetaSuppressedException;
import io.github.hyshmily.zeta.ZetaSuppressedException.Reason;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Batch failure aggregation, {@link HotKeyCache#getAll} batch admission and reload seams, and
 * {@link HotKeyCache#renewBatchAsync} contracts.
 */
@ZetaContractTest
class BatchOperationsSpecTest {

  private static Throwable rethrow(BatchFailures failures) {
    try {
      failures.rethrow();
    } catch (RuntimeException | Error thrown) {
      return thrown;
    }
    throw new AssertionError("rethrow() must throw the surviving primary failure");
  }

  private static ZetaFixture noJitterFixture(VirtualClock clock) {
    return ZetaFixture.builder()
      .clock(clock)
      .cacheProperties(props -> props.setTtlJitter(0.0d))
      .build();
  }

  @Test
  @DisplayName(
    "BatchFailures preserves first failure, deduplicates identity and suppression reason, and promotes Error"
  )
  void batchFailuresSelectionAndPromotion() {
    IllegalStateException first = new IllegalStateException("first");
    IllegalArgumentException second = new IllegalArgumentException("second");
    IllegalStateException third = new IllegalStateException("third");
    BatchFailures deduped = new BatchFailures(first);
    deduped.record(first);
    deduped.record(second);
    deduped.record(second);
    deduped.record(third);
    Throwable kept = rethrow(deduped);
    assertThat(kept).isSameAs(first);
    assertThat(kept.getSuppressed()).containsExactly(second, third);

    ZetaSuppressedException timeoutA = new ZetaSuppressedException("a", Reason.TIMEOUT);
    ZetaSuppressedException timeoutB = new ZetaSuppressedException("b", Reason.TIMEOUT);
    ZetaSuppressedException breaker = new ZetaSuppressedException("c", Reason.BREAKER_OPEN);
    BatchFailures byReason = new BatchFailures(timeoutA);
    byReason.record(timeoutB);
    byReason.record(breaker);
    Throwable reasonThrown = rethrow(byReason);
    assertThat(reasonThrown).isSameAs(timeoutA);
    assertThat(reasonThrown.getSuppressed()).containsExactly(breaker);

    AssertionError fatal = new AssertionError("fatal");
    BatchFailures promoted = new BatchFailures(first);
    promoted.record(fatal);
    promoted.record(second);
    Throwable promotedThrown = rethrow(promoted);
    assertThat(promotedThrown).isSameAs(fatal);
    assertThat(promotedThrown.getSuppressed()).containsExactly(first, second);

    AssertionError firstError = new AssertionError("first-error");
    OutOfMemoryError laterError = new OutOfMemoryError("later");
    BatchFailures firstErrorWins = new BatchFailures(firstError);
    firstErrorWins.record(laterError);
    Throwable errorThrown = rethrow(firstErrorWins);
    assertThat(errorThrown).isSameAs(firstError);
    assertThat(errorThrown.getSuppressed()).containsExactly(laterError);
  }

  @Test
  @DisplayName("getAll routes misses to loadBatch, soft-expired hits to reloadBatch, and skips declined stores")
  void getAllBatchLoadAndReloadSeams(VirtualClock clock) {
    try (ZetaFixture fixture = noJitterFixture(clock)) {
      RecordingBatchLoader declined = new RecordingBatchLoader();
      declined.admit = false;

      assertThat(fixture.cache().getAll(List.of("a"), declined, GetPolicy.defaults())).containsEntry("a", "v-a");
      assertThat(fixture.cache().getAll(List.of("a"), declined, GetPolicy.defaults())).containsEntry("a", "v-a");
      assertThat(fixture.cache().<String>peek("a")).isNull();
      assertThat(declined.loadCalls).hasValue(2);

      RecordingBatchLoader loader = new RecordingBatchLoader();
      Map<String, String> loaded = fixture.cache().getAll(List.of("m1", "m2"), loader, GetPolicy.defaults());
      assertThat(loaded).containsEntry("m1", "v-m1").containsEntry("m2", "v-m2");
      assertThat(loader.loadCalls).hasValue(1);
      assertThat(loader.reloadCalls).hasValue(0);

      fixture.cache().put("fresh", "f0", 60_000L, 30_000L, false, false);
      fixture.cache().put("k1", "old1", 60_000L, 1_000L, false, false);
      fixture.cache().put("k2", "old2", 60_000L, 1_000L, false, false);
      clock.advance(Duration.ofSeconds(2));

      RecordingBatchLoader mixed = new RecordingBatchLoader();
      Map<String, String> result = fixture
        .cache()
        .getAll(List.of("fresh", "k1", "k2", "miss"), mixed, GetPolicy.defaults());
      assertThat(result).containsExactlyInAnyOrderEntriesOf(
        Map.of("fresh", "f0", "k1", "old1", "k2", "old2", "miss", "v-miss")
      );
      assertThat(mixed.loadCalls).hasValue(1);
      assertThat(mixed.loadedBatches)
        .singleElement()
        .satisfies(keys -> assertThat(keys).containsExactly("miss"));
      assertThat(mixed.reloadCalls).hasValue(1);
      assertThat(mixed.reloadedBatches)
        .singleElement()
        .satisfies(keys -> assertThat(keys).containsExactlyInAnyOrder("k1", "k2"));
      assertThat(fixture.cache().<String>peek("k1")).isEqualTo("r-k1");
      assertThat(fixture.cache().<String>peek("k2")).isEqualTo("r-k2");
    }
  }

  @Test
  @DisplayName("value-only admitting and throwing isCacheable decline only affected keys without failing the batch")
  void batchAdmissionHandlesNullDeclineAndPredicateFailure() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      BatchCacheLoader<String> admitting = BatchCacheLoader.admitting(
        keys -> {
          Map<String, String> out = new LinkedHashMap<>();
          out.put("admit", "ok-1");
          out.put("decline", "skip-2");
          out.put("missing", null);
          return out;
        },
        value -> value.startsWith("ok-")
      );
      Map<String, String> admitted = fixture
        .cache()
        .getAll(List.of("admit", "decline", "missing"), admitting, GetPolicy.defaults());
      assertThat(admitted).containsExactlyInAnyOrderEntriesOf(Map.of("admit", "ok-1", "decline", "skip-2"));
      assertThat(fixture.cache().<String>peek("admit")).isEqualTo("ok-1");
      assertThat(fixture.cache().<String>peek("decline")).isNull();
      assertThat(fixture.cache().<String>peek("missing")).isNull();

      BatchCacheLoader<String> throwing = new BatchCacheLoader<>() {
        @Override
        public Map<String, String> loadBatch(Set<String> keys) {
          Map<String, String> out = new LinkedHashMap<>();
          keys.forEach(key -> out.put(key, "v-" + key));
          return out;
        }

        @Override
        public boolean isCacheable(String key, String value) {
          if (key.equals("x")) {
            throw new IllegalStateException("broken predicate");
          }
          return true;
        }
      };
      Map<String, String> result = fixture.cache().getAll(List.of("x", "y"), throwing, GetPolicy.defaults());
      assertThat(result).containsExactlyInAnyOrderEntriesOf(Map.of("x", "v-x", "y", "v-y"));
      assertThat(fixture.cache().<String>peek("x")).isNull();
      assertThat(fixture.cache().<String>peek("y")).isEqualTo("v-y");
    }
  }

  @Test
  @DisplayName("renewBatchAsync reloads residents in one call, skips absent keys, handles empty, and honors admission")
  void renewBatchAsyncContracts(VirtualClock clock) throws Exception {
    try (ZetaFixture fixture = noJitterFixture(clock)) {
      fixture.cache().put("users:1", "v1", 60_000L, 1_000L, false, false);
      fixture.cache().put("users:2", "v2", 60_000L, 1_000L, false, false);
      clock.advance(Duration.ofSeconds(2));
      assertThat(fixture.rawCache().getIfPresent("users:1").getSoftExpireAtMs()).isLessThanOrEqualTo(
        TimeSource.monotonicMillis()
      );

      AtomicInteger calls = new AtomicInteger();
      List<Set<String>> requested = new CopyOnWriteArrayList<>();
      BatchCacheLoader<String> loader = keys -> {
        calls.incrementAndGet();
        requested.add(Set.copyOf(keys));
        Map<String, String> loaded = new HashMap<>();
        keys.forEach(key -> loaded.put(key, "renewed-" + key));
        return loaded;
      };

      Map<String, WarmOutcome> outcomes = fixture
        .cache()
        .renewBatchAsync(List.of("users:1", "users:2", "users:missing"), loader)
        .toCompletableFuture()
        .get(5, TimeUnit.SECONDS);

      assertThat(outcomes).containsExactly(
        Map.entry("users:1", WarmOutcome.STORED),
        Map.entry("users:2", WarmOutcome.STORED),
        Map.entry("users:missing", WarmOutcome.ABSENT_OR_EXPIRED)
      );
      assertThat(calls).hasValue(1);
      assertThat(requested.get(0)).containsExactlyInAnyOrder("users:1", "users:2");
      CacheEntry renewed = fixture.rawCache().getIfPresent("users:1");
      assertThat(renewed.value()).isEqualTo("renewed-users:1");
      assertThat(renewed.getHardTtlMs()).isEqualTo(60_000L);
      assertThat(renewed.getSoftExpireAtMs()).isGreaterThan(TimeSource.monotonicMillis());
      assertThat(fixture.rawCache().getIfPresent("users:missing")).isNull();

      AtomicInteger emptyCalls = new AtomicInteger();
      Map<String, WarmOutcome> empty = fixture
        .cache()
        .renewBatchAsync(List.of(), keys -> {
          emptyCalls.incrementAndGet();
          return Map.of();
        })
        .toCompletableFuture()
        .get(5, TimeUnit.SECONDS);
      assertThat(empty).isEmpty();
      assertThat(emptyCalls).hasValue(0);

      Set<String> declinedSeen = new HashSet<>();
      BatchCacheLoader<String> declining = BatchCacheLoader.admitting(
        keys -> {
          declinedSeen.addAll(keys);
          return Map.of("users:1", "candidate");
        },
        (key, value) -> false
      );
      Map<String, WarmOutcome> declined = fixture
        .cache()
        .renewBatchAsync(List.of("users:1"), declining)
        .toCompletableFuture()
        .get(5, TimeUnit.SECONDS);
      assertThat(declinedSeen).containsExactly("users:1");
      assertThat(declined).containsEntry("users:1", WarmOutcome.DECLINED);
      assertThat(fixture.rawCache().getIfPresent("users:1").value()).isEqualTo("renewed-users:1");
    }
  }

  private static final class RecordingBatchLoader implements BatchCacheLoader<String> {

    private final List<Set<String>> reloadedBatches = new ArrayList<>();
    private final List<Set<String>> loadedBatches = new ArrayList<>();
    private final AtomicInteger reloadCalls = new AtomicInteger();
    private final AtomicInteger loadCalls = new AtomicInteger();
    private boolean admit = true;

    @Override
    public Map<String, String> loadBatch(Set<String> keys) {
      loadCalls.incrementAndGet();
      loadedBatches.add(keys);
      return build(keys, "v-");
    }

    @Override
    public Map<String, String> reloadBatch(Set<String> keys) {
      reloadCalls.incrementAndGet();
      reloadedBatches.add(keys);
      return build(keys, "r-");
    }

    @Override
    public boolean isCacheable(String key, String value) {
      return admit;
    }

    private static Map<String, String> build(Set<String> keys, String prefix) {
      Map<String, String> out = new LinkedHashMap<>();
      keys.forEach(key -> out.put(key, prefix + key));
      return out;
    }
  }
}
