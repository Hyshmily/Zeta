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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoadStatus;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoaderOutcome;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.policy.DefaultWarmRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import java.util.AbstractMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Batch flight behaviour: one source call per shard, deduplication in both directions, and the
 * settlement rules that keep a batch's followers from hanging.
 */
@Timeout(10)
class SingleFlightBatchTest {

  private ExecutorService executor;
  private SingleFlight singleFlight;

  @BeforeEach
  void setUp() {
    executor = Executors.newCachedThreadPool();
    singleFlight = new SingleFlight(1000, 10, 5, executor, Runnable::run, shardedBreakers());
  }

  /**
   * Breakers sharded by the key policy: the two families this fixture reads resolve to two shards,
   * which is what makes a failing family observable beside a healthy one.
   */
  private static CircuitBreakerRegistry shardedBreakers() {
    ZetaProperties properties = new ZetaProperties();
    KeyPolicyRegistry policies = new KeyPolicyRegistry(properties);
    DefaultWarmRegistry warm = DefaultWarmRegistry.create(policies);
    warm.pattern("users:*", rule -> rule.disableWarm());
    warm.pattern("orders:*", rule -> rule.disableWarm());
    policies.validateAndFreeze();
    return new CircuitBreakerRegistry(properties.getCircuitBreaker(), 100, policies);
  }

  @AfterEach
  void tearDown() {
    singleFlight.close();
    executor.shutdownNow();
  }

  @Test
  void oneSourceCallPerShardAndOneCommitPerKey() {
    List<Set<String>> calls = new CopyOnWriteArrayList<>();
    Map<String, String> committed = new ConcurrentHashMap<>();

    Map<String, LoaderOutcome<String>> outcomes = singleFlight.loadBatch(
      List.of("users:1", "users:2", "users:1"),
      keys -> {
        calls.add(keys);
        return Map.of("users:1", "a", "users:2", "b");
      },
      false,
      committed::put
    );

    assertThat(calls).hasSize(1);
    assertThat(calls.get(0)).containsExactlyInAnyOrder("users:1", "users:2");
    assertThat(outcomes).containsOnlyKeys("users:1", "users:2");
    assertThat(outcomes.get("users:1").status()).isEqualTo(LoadStatus.LOADED);
    assertThat(committed).containsExactlyInAnyOrderEntriesOf(Map.of("users:1", "a", "users:2", "b"));
  }

  @Test
  void batchJoinsAnInFlightSingleKeyReadInsteadOfQueryingItAgain() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    Future<LoaderOutcome<String>> single = executor.submit(() ->
      singleFlight.load(
        "users:1",
        () -> {
          started.countDown();
          await(release);
          return "from-single";
        },
        false,
        value -> {}
      )
    );
    assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

    List<Set<String>> batchCalls = new CopyOnWriteArrayList<>();
    CountDownLatch batchCalled = new CountDownLatch(1);
    Future<Map<String, LoaderOutcome<String>>> batch = executor.submit(() ->
      singleFlight.loadBatch(
        List.of("users:1", "users:2"),
        keys -> {
          batchCalls.add(keys);
          batchCalled.countDown();
          return Map.of("users:2", "from-batch");
        },
        false,
        (key, value) -> {}
      )
    );

    // The batch must not wait for users:1 before answering users:2.
    assertThat(batchCalled.await(5, TimeUnit.SECONDS)).isTrue();
    release.countDown();

    assertThat(batch.get(5, TimeUnit.SECONDS).get("users:1").value()).isEqualTo("from-single");
    assertThat(batchCalls).hasSize(1);
    assertThat(batchCalls.get(0)).containsExactly("users:2");
    assertThat(single.get(5, TimeUnit.SECONDS).value()).isEqualTo("from-single");
  }

  @Test
  void singleKeyJoinsAnInFlightBatchInsteadOfQueryingItAgain() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    Future<Map<String, LoaderOutcome<String>>> batch = executor.submit(() ->
      singleFlight.loadBatch(
        List.of("users:1", "users:2"),
        keys -> {
          started.countDown();
          await(release);
          return Map.of("users:1", "from-batch", "users:2", "from-batch");
        },
        false,
        (key, value) -> {}
      )
    );
    assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

    AtomicInteger singleReads = new AtomicInteger();
    CountDownLatch singleStarted = new CountDownLatch(1);
    Future<LoaderOutcome<String>> single = executor.submit(() -> {
      singleStarted.countDown();
      return singleFlight.load(
        "users:1",
        () -> {
          singleReads.incrementAndGet();
          return "from-single";
        },
        false,
        value -> {}
      );
    });
    assertThat(singleStarted.await(5, TimeUnit.SECONDS)).isTrue();

    // A reader that did not join would answer immediately; a joined one is still waiting on the
    // batch. The timed get is the proof, not a sleep.
    assertThatThrownBy(() -> single.get(200, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);

    release.countDown();

    assertThat(single.get(5, TimeUnit.SECONDS).value()).isEqualTo("from-batch");
    assertThat(singleReads).hasValue(0);
    assertThat(batch.get(5, TimeUnit.SECONDS).get("users:1").value()).isEqualTo("from-batch");
  }

  @Test
  void aFailingShardDoesNotFailAHealthyOne() {
    Map<String, String> committed = new ConcurrentHashMap<>();
    Map<String, LoaderOutcome<String>> outcomes = singleFlight.loadBatch(
      List.of("users:1", "orders:1"),
      keys -> {
        if (keys.iterator().next().startsWith("users:")) {
          throw new IllegalStateException("source down");
        }
        return Map.of("orders:1", "ok");
      },
      false,
      committed::put
    );

    assertThat(outcomes.get("users:1").status()).isEqualTo(LoadStatus.FAILED);
    assertThat(outcomes.get("orders:1").status()).isEqualTo(LoadStatus.LOADED);
    assertThat(committed).containsExactlyEntriesOf(Map.of("orders:1", "ok"));
  }

  @Test
  void closeDuringTheSourceCallSuppressesEveryKeyAndCommitsNothing() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    List<String> committed = new CopyOnWriteArrayList<>();
    Future<Map<String, LoaderOutcome<String>>> batch = executor.submit(() ->
      singleFlight.loadBatch(
        List.of("users:1", "users:2"),
        keys -> {
          started.countDown();
          await(release);
          return Map.of("users:1", "a", "users:2", "b");
        },
        false,
        (key, value) -> committed.add(key)
      )
    );
    assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

    singleFlight.close();
    release.countDown();

    Map<String, LoaderOutcome<String>> outcomes = batch.get(5, TimeUnit.SECONDS);
    assertThat(outcomes.get("users:1").status()).isEqualTo(LoadStatus.SUPPRESSED_EXECUTOR);
    assertThat(outcomes.get("users:2").status()).isEqualTo(LoadStatus.SUPPRESSED_EXECUTOR);
    assertThat(committed).isEmpty();
  }

  @Test
  void anInvalidateDuringTheReadKeepsTheValueButSkipsTheCommit() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    List<String> committed = new CopyOnWriteArrayList<>();
    Future<Map<String, LoaderOutcome<String>>> batch = executor.submit(() ->
      singleFlight.loadBatch(
        List.of("users:1", "users:2"),
        keys -> {
          started.countDown();
          await(release);
          return Map.of("users:1", "a", "users:2", "b");
        },
        false,
        (key, value) -> committed.add(key)
      )
    );
    assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

    singleFlight.invalidate("users:1");
    release.countDown();

    Map<String, LoaderOutcome<String>> outcomes = batch.get(5, TimeUnit.SECONDS);
    assertThat(outcomes.get("users:1").value()).isEqualTo("a");
    assertThat(outcomes.get("users:2").value()).isEqualTo("b");
    assertThat(committed).containsExactly("users:2");
  }

  @Test
  void aReaderErrorSettlesTheShardAndLeavesNoFlightBehind() {
    AtomicInteger reads = new AtomicInteger();
    assertThatThrownBy(() ->
      singleFlight.loadBatch(
        List.of("users:1", "users:2"),
        keys -> {
          throw new AssertionError("fatal");
        },
        true,
        (key, value) -> {}
      )
    ).isInstanceOf(AssertionError.class);

    // A retry must elect a fresh flight: a settled one would have been joined and hung.
    Map<String, LoaderOutcome<String>> retry = singleFlight.loadBatch(
      List.of("users:1"),
      keys -> Map.of("users:1", "recovered-" + reads.incrementAndGet()),
      true,
      (key, value) -> {}
    );
    assertThat(retry.get("users:1").value()).isEqualTo("recovered-1");
  }

  @Test
  void aTimedOutBatchIsSuppressedOncePerShard() {
    singleFlight.close();
    singleFlight = new SingleFlight(
      1000,
      10,
      1,
      executor,
      Runnable::run,
      new CircuitBreakerRegistry(new ZetaProperties.CircuitBreaker(), 100, null)
    );

    Map<String, LoaderOutcome<String>> outcomes = singleFlight.loadBatch(
      List.of("users:1", "users:2"),
      keys -> {
        sleep(3000);
        return Map.of("users:1", "late", "users:2", "late");
      },
      false,
      (key, value) -> {}
    );

    assertThat(outcomes.get("users:1").status()).isEqualTo(LoadStatus.SUPPRESSED_TIMEOUT);
    assertThat(outcomes.get("users:2").status()).isEqualTo(LoadStatus.SUPPRESSED_TIMEOUT);
    assertThat(singleFlight.loadTimeoutCount()).isEqualTo(1);
  }

  @Test
  void isolatedBatchReportsEachShardIndependently() {
    Map<String, LoaderOutcome<String>> outcomes = singleFlight.loadBatchIsolated(
      List.of("users:1", "orders:1"),
      keys -> {
        if (keys.iterator().next().startsWith("users:")) {
          throw new IllegalStateException("source down");
        }
        return Map.of("orders:1", "ok");
      }
    );

    assertThat(outcomes.get("users:1").status()).isEqualTo(LoadStatus.FAILED);
    assertThat(outcomes.get("orders:1").value()).isEqualTo("ok");
  }

  @Test
  void aCallerRunsBatchKeepsTheCallersThread() {
    List<String> threads = new CopyOnWriteArrayList<>();
    Map<String, String> committed = new LinkedHashMap<>();
    String caller = Thread.currentThread().getName();

    Map<String, LoaderOutcome<String>> outcomes = singleFlight.loadBatch(
      List.of("users:1", "orders:1"),
      keys -> {
        threads.add(Thread.currentThread().getName());
        String key = keys.iterator().next();
        return Map.of(key, "v-" + key);
      },
      true,
      committed::put
    );

    assertThat(threads).containsOnly(caller);
    assertThat(outcomes.values()).allMatch(outcome -> outcome.status() == LoadStatus.LOADED);
    assertThat(committed).hasSize(2);
  }

  @Test
  void callerRunsBatchAfterCloseDoesNotInvokeSource() {
    singleFlight.close();
    AtomicInteger calls = new AtomicInteger();

    Map<String, LoaderOutcome<String>> outcomes = singleFlight.loadBatch(
      List.of("users:1", "users:2"),
      keys -> {
        calls.incrementAndGet();
        return Map.of("users:1", "a", "users:2", "b");
      },
      true,
      (key, value) -> {}
    );

    assertThat(calls).hasValue(0);
    assertThat(outcomes.get("users:1").status()).isEqualTo(LoadStatus.SUPPRESSED_EXECUTOR);
    assertThat(outcomes.get("users:2").status()).isEqualTo(LoadStatus.SUPPRESSED_EXECUTOR);
  }

  @Test
  void reentrantLoadBatchFailsFastWithoutCallingSourceForSiblingKeys() {
    AtomicInteger innerCalls = new AtomicInteger();

    Map<String, LoaderOutcome<String>> outer = singleFlight.loadBatch(
      List.of("users:1"),
      keys -> {
        assertThatThrownBy(() ->
          singleFlight.loadBatch(
            List.of("users:1", "users:2"),
            innerKeys -> {
              innerCalls.incrementAndGet();
              return Map.of("users:2", "nested");
            },
            true,
            (k, v) -> {}
          )
        ).isInstanceOf(IllegalStateException.class);
        return Map.of("users:1", "ok");
      },
      true,
      (k, v) -> {}
    );

    assertThat(innerCalls).as("re-entrant shard fails before issuing any source call").hasValue(0);
    assertThat(outer.get("users:1").value()).isEqualTo("ok");
  }

  @Test
  void multiShardReentrantLoadBatchFailsFastBeforeIssuingEarlierShardSourceCall() {
    AtomicInteger innerCalls = new AtomicInteger();

    Map<String, LoaderOutcome<String>> outer = singleFlight.loadBatch(
      List.of("users:1"),
      keys -> {
        assertThatThrownBy(() ->
          singleFlight.loadBatch(
            List.of("orders:1", "users:1"),
            innerKeys -> {
              innerCalls.incrementAndGet();
              return Map.of("orders:1", "nested");
            },
            true,
            (k, v) -> {}
          )
        ).isInstanceOf(IllegalStateException.class);
        return Map.of("users:1", "ok");
      },
      true,
      (k, v) -> {}
    );

    assertThat(innerCalls).as("multi-shard re-entry fails before dispatching shard 1").hasValue(0);
    assertThat(outer.get("users:1").value()).isEqualTo("ok");
  }

  @Test
  void callerRunsErrorIsRethrownEvenWhenCloseRacesDuringSourceCall() {
    AssertionError fatal = new AssertionError("oom-like fatal");

    assertThatThrownBy(() ->
      singleFlight.loadBatch(
        List.of("users:1", "users:2"),
        keys -> {
          singleFlight.close();
          throw fatal;
        },
        true,
        (k, v) -> {}
      )
    ).isSameAs(fatal);
  }

  @Test
  void loadBatchAsyncDispatchesOneSourceCallPerShard() {
    List<Set<String>> calls = new CopyOnWriteArrayList<>();
    Map<String, String> committed = new ConcurrentHashMap<>();

    Map<String, CompletableFuture<LoaderOutcome<String>>> futures = singleFlight.loadBatchAsync(
      List.of("users:1", "users:2", "orders:1"),
      keys -> {
        calls.add(keys);
        Map<String, String> out = new LinkedHashMap<>();
        keys.forEach(k -> out.put(k, "v-" + k));
        return out;
      },
      committed::put
    );

    assertThat(futures).containsOnlyKeys("users:1", "users:2", "orders:1");
    assertThat(futures.get("users:1").join().value()).isEqualTo("v-users:1");
    assertThat(futures.get("users:2").join().value()).isEqualTo("v-users:2");
    assertThat(futures.get("orders:1").join().value()).isEqualTo("v-orders:1");
    assertThat(calls).hasSize(2);
    assertThat(committed).hasSize(3);
  }

  @Test
  void isolatedBatchThrowingMapRecordsBreakerFailureNotSuccess() {
    CircuitBreaker breaker = mock(CircuitBreaker.class);
    when(breaker.tryAcquireStamp()).thenReturn(7L);
    CircuitBreakerRegistry registry = mock(CircuitBreakerRegistry.class);
    when(registry.shardOf(anyString())).thenReturn("users:*");
    when(registry.breakerForShard("users:*")).thenReturn(breaker);

    SingleFlight sf = new SingleFlight(1000, 10, 5, executor, Runnable::run, registry);
    try {
      Map<String, String> brokenMap = new AbstractMap<>() {
        @Override
        public String get(Object key) {
          throw new IllegalStateException("map exploded");
        }

        @Override
        public boolean isEmpty() {
          return false;
        }

        @Override
        public Set<Entry<String, String>> entrySet() {
          return Set.of();
        }
      };

      Map<String, LoaderOutcome<String>> outcomes = sf.loadBatchIsolated(List.of("users:1"), keys -> brokenMap);

      assertThat(outcomes.get("users:1").status()).isEqualTo(LoadStatus.FAILED);
      verify(breaker).onFailure(any(IllegalStateException.class), eq(7L));
      verify(breaker, never()).onSuccess(anyLong());
    } finally {
      sf.close();
    }
  }

  @Test
  void overlappingConcurrentBatchesInOppositeOrdersNeverDeadlock() throws Exception {
    for (boolean callerRuns : new boolean[] { false, true }) {
      for (int i = 0; i < 10; i++) {
        String u = "users:overlap-" + callerRuns + "-" + i;
        String o = "orders:overlap-" + callerRuns + "-" + i;
        CountDownLatch go = new CountDownLatch(1);

        Future<Map<String, LoaderOutcome<String>>> first = executor.submit(() -> {
          await(go);
          return singleFlight.loadBatch(
            List.of(u, o),
            keys -> {
              String key = keys.iterator().next();
              Thread.yield();
              return Map.of(key, "v-" + key);
            },
            callerRuns,
            (k, v) -> {}
          );
        });
        Future<Map<String, LoaderOutcome<String>>> second = executor.submit(() -> {
          await(go);
          return singleFlight.loadBatch(
            List.of(o, u),
            keys -> {
              String key = keys.iterator().next();
              Thread.yield();
              return Map.of(key, "v-" + key);
            },
            callerRuns,
            (k, v) -> {}
          );
        });
        go.countDown();

        Map<String, LoaderOutcome<String>> r1 = first.get(5, TimeUnit.SECONDS);
        Map<String, LoaderOutcome<String>> r2 = second.get(5, TimeUnit.SECONDS);
        assertThat(r1.get(u).value()).isEqualTo("v-" + u);
        assertThat(r1.get(o).value()).isEqualTo("v-" + o);
        assertThat(r2.get(u).value()).isEqualTo("v-" + u);
        assertThat(r2.get(o).value()).isEqualTo("v-" + o);
      }
    }
  }

  private static void await(CountDownLatch latch) {
    try {
      latch.await(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}
