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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoadStatus;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoaderOutcome;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link SingleFlight} deduplication, key isolation, caller-runs merging, re-entrancy
 * rejection, and leader-only circuit-breaker accounting.
 */
@ZetaUnitTest
class SingleFlightCoalescingTest {

  private CircuitBreaker disabledBreaker;
  private SingleFlight singleFlight;
  private ExecutorService executor;

  @BeforeEach
  void setUp() {
    executor = Executors.newCachedThreadPool();
    disabledBreaker = new CircuitBreaker(new ZetaCircuitBreakerProperties());
    singleFlight = newFlight(1000, 10, 5000, executor, registryOf(disabledBreaker));
  }

  @AfterEach
  void tearDown() {
    singleFlight.close();
    shutdownAndAwait(executor);
  }

  @Test
  void loadOutcome_shouldReturnValue() {
    LoaderOutcome<String> result = loadOutcome(singleFlight, "key", () -> "value");
    assertThat(result.status()).isEqualTo(LoadStatus.LOADED);
    assertThat(result.value()).isEqualTo("value");
  }

  @Test
  void loadOutcomeCallerRuns_shouldExecuteReaderOnCallingThread() {
    Thread caller = Thread.currentThread();
    AtomicReference<Thread> loaderThread = new AtomicReference<>();

    LoaderOutcome<String> outcome = loadOutcomeCallerRuns(singleFlight, "key", () -> {
      loaderThread.set(Thread.currentThread());
      return "value";
    });

    assertThat(outcome.status()).isEqualTo(LoadStatus.LOADED);
    assertThat(outcome.value()).isEqualTo("value");
    assertThat(loaderThread.get()).isSameAs(caller);
  }

  @Test
  void loadOutcomeCallerRuns_shouldMergeConcurrentFollowerOntoLeader() throws Exception {
    ExecutorService leaderPool = Executors.newSingleThreadExecutor();
    AtomicInteger calls = new AtomicInteger();
    try (RaceGate gate = new RaceGate()) {
      Future<LoaderOutcome<String>> leader = leaderPool.submit(() ->
        loadOutcomeCallerRuns(singleFlight, "key", () -> {
          calls.incrementAndGet();
          gate.arriveAndWait("leader-running");
          return "value";
        })
      );
      gate.awaitArrivals("leader-running", 1);

      ExecutorService followerPool = Executors.newSingleThreadExecutor();
      AtomicReference<Thread> followerThread = new AtomicReference<>();
      try {
        Future<LoaderOutcome<String>> follower = followerPool.submit(() -> {
          followerThread.set(Thread.currentThread());
          return loadOutcomeCallerRuns(singleFlight, "key", () -> {
            calls.incrementAndGet();
            return "other";
          });
        });
        Await.until(() -> isParked(followerThread.get()));

        gate.release("leader-running");
        assertThat(follower.get(5, TimeUnit.SECONDS).status()).isEqualTo(LoadStatus.LOADED);
        assertThat(follower.get(5, TimeUnit.SECONDS).value()).isEqualTo("value");
        assertThat(leader.get(5, TimeUnit.SECONDS).value()).isEqualTo("value");
        assertThat(calls).hasValue(1);
      } finally {
        shutdownAndAwait(followerPool);
      }
    } finally {
      shutdownAndAwait(leaderPool);
    }
  }

  @Test
  void loadOutcomeCallerRuns_shouldRejectSameKeyReentry() {
    LoaderOutcome<String> outcome = loadOutcomeCallerRuns(singleFlight, "key", () ->
      loadOutcomeCallerRuns(singleFlight, "key", () -> "inner").value()
    );

    assertThat(outcome.status()).isEqualTo(LoadStatus.FAILED);
    assertThat(outcome.cause()).isInstanceOf(IllegalStateException.class).hasMessageContaining("re-entrant");
  }

  @Test
  void loadOutcome_shouldRejectSameKeyReentryOnExecutorThread() {
    LoaderOutcome<String> outcome = loadOutcome(singleFlight, "key", () ->
      loadOutcome(singleFlight, "key", () -> "inner").value()
    );

    assertThat(outcome.status()).isEqualTo(LoadStatus.FAILED);
    assertThat(outcome.cause()).isInstanceOf(IllegalStateException.class).hasMessageContaining("re-entrant");
  }

  @Test
  void load_shouldInvokeSupplierExactlyOnceForConcurrentCalls() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    List<LoaderOutcome<String>> outcomes = runConcurrentWaiters(singleFlight, 5, () -> {
      calls.incrementAndGet();
      return "deduped";
    });

    assertThat(calls).hasValue(1);
    assertThat(outcomes)
      .hasSize(5)
      .allMatch(o -> o.status() == LoadStatus.LOADED && "deduped".equals(o.value()));
  }

  @Test
  void load_withDifferentKeys_shouldRunConcurrentlyWithoutDeduplication() throws Exception {
    ExecutorService callers = Executors.newFixedThreadPool(2);
    AtomicInteger calls = new AtomicInteger();
    try (RaceGate gate = new RaceGate()) {
      Future<LoaderOutcome<String>> f1 = callers.submit(() ->
        loadOutcome(singleFlight, "keyA", () -> {
          calls.incrementAndGet();
          gate.arriveAndWait("both-in-flight");
          return "valueA";
        })
      );
      Future<LoaderOutcome<String>> f2 = callers.submit(() ->
        loadOutcome(singleFlight, "keyB", () -> {
          calls.incrementAndGet();
          gate.arriveAndWait("both-in-flight");
          return "valueB";
        })
      );
      gate.awaitArrivals("both-in-flight", 2);
      gate.release("both-in-flight");

      assertThat(f1.get(5, TimeUnit.SECONDS).value()).isEqualTo("valueA");
      assertThat(f2.get(5, TimeUnit.SECONDS).value()).isEqualTo("valueB");
      assertThat(calls).hasValue(2);
    } finally {
      shutdownAndAwait(callers);
    }
  }

  @Test
  void estimatedInFlightSize_shouldTrackActiveLoadsAndReturnToZero() {
    assertThat(singleFlight.estimatedInFlightSize()).isNotNegative();
    loadOutcome(singleFlight, "k1", () -> "v1");
    assertThat(singleFlight.estimatedInFlightSize()).isZero();
  }

  @Test
  void load_withSmallMaxSize_shouldCompleteDistinctKeysCleanly() throws Exception {
    SingleFlight limited = newFlight(1, 10, 5000, executor, registryOf(disabledBreaker));
    ExecutorService callers = Executors.newFixedThreadPool(5);
    AtomicInteger seq = new AtomicInteger();
    List<Future<LoaderOutcome<String>>> futures = new ArrayList<>(5);
    try (RaceGate gate = new RaceGate()) {
      for (int i = 0; i < 5; i++) {
        futures.add(
          callers.submit(() -> {
            String key = "k" + seq.incrementAndGet();
            return loadOutcome(limited, key, () -> {
              gate.arriveAndWait("distinct");
              return "v-" + key;
            });
          })
        );
      }
      gate.awaitArrivals("distinct", 5);
      gate.release("distinct");
      for (Future<LoaderOutcome<String>> future : futures) {
        assertThat(future.get(5, TimeUnit.SECONDS).status()).isEqualTo(LoadStatus.LOADED);
      }
      assertThat(limited.estimatedInFlightSize()).isZero();
    } finally {
      limited.close();
      shutdownAndAwait(callers);
    }
  }

  @Test
  void loadCollection_shouldReturnAllKeys() {
    Map<String, Optional<String>> result = loadAll(singleFlight, List.of("a", "b", "c"), key -> "val-" + key);
    assertThat(result)
      .hasSize(3)
      .containsEntry("a", Optional.of("val-a"))
      .containsEntry("b", Optional.of("val-b"))
      .containsEntry("c", Optional.of("val-c"));
  }

  @Test
  void loadCollection_withEmptyInput_shouldReturnEmptyMap() {
    Map<String, Optional<String>> result = loadAll(singleFlight, List.of(), key -> {
      throw new AssertionError("reader must not be called");
    });
    assertThat(result).isEmpty();
  }

  @Test
  void loadOutcome_concurrentWaitersOnSingleFailure_countsBreakerOnce() throws Exception {
    CircuitBreaker breaker = mock(CircuitBreaker.class);
    when(breaker.tryAcquireStamp()).thenReturn(CircuitBreaker.INITIAL_GENERATION);
    SingleFlight sf = newFlight(1000, 10, 5000, executor, registryOf(breaker));
    AtomicInteger calls = new AtomicInteger();
    try {
      List<LoaderOutcome<String>> outcomes = runConcurrentWaiters(sf, 30, () -> {
        calls.incrementAndGet();
        throw new RuntimeException("boom");
      });

      assertThat(calls).hasValue(1);
      assertThat(outcomes)
        .hasSize(30)
        .allMatch(o -> o.status() == LoadStatus.FAILED);
      verify(breaker, times(1)).tryAcquireStamp();
      verify(breaker, times(1)).onFailure(any(Throwable.class), eq(CircuitBreaker.INITIAL_GENERATION));
      verify(breaker, times(0)).onSuccess(anyLong());
    } finally {
      sf.close();
    }
  }

  @Test
  void loadOutcome_concurrentWaitersOnSingleSuccess_countsBreakerOnce() throws Exception {
    CircuitBreaker breaker = mock(CircuitBreaker.class);
    when(breaker.tryAcquireStamp()).thenReturn(CircuitBreaker.INITIAL_GENERATION);
    SingleFlight sf = newFlight(1000, 10, 5000, executor, registryOf(breaker));
    AtomicInteger calls = new AtomicInteger();
    try {
      List<LoaderOutcome<String>> outcomes = runConcurrentWaiters(sf, 30, () -> {
        calls.incrementAndGet();
        return "v";
      });

      assertThat(calls).hasValue(1);
      assertThat(outcomes)
        .hasSize(30)
        .allMatch(o -> o.status() == LoadStatus.LOADED && "v".equals(o.value()));
      verify(breaker, times(1)).tryAcquireStamp();
      verify(breaker, times(1)).onSuccess(CircuitBreaker.INITIAL_GENERATION);
      verify(breaker, times(0)).onFailure(any(Throwable.class), anyLong());
    } finally {
      sf.close();
    }
  }

  private static List<LoaderOutcome<String>> runConcurrentWaiters(
    SingleFlight sf,
    int waiters,
    Supplier<String> body
  ) throws Exception {
    List<LoaderOutcome<String>> outcomes = Collections.synchronizedList(new ArrayList<>(waiters));
    List<Thread> callerThreads = Collections.synchronizedList(new ArrayList<>(waiters));
    ExecutorService callers = Executors.newFixedThreadPool(waiters);
    CountDownLatch pastStart = new CountDownLatch(waiters);
    CountDownLatch ready = new CountDownLatch(waiters);
    CountDownLatch go = new CountDownLatch(1);
    List<Future<?>> futures = new ArrayList<>(waiters);
    try (RaceGate gate = new RaceGate()) {
      for (int i = 0; i < waiters; i++) {
        futures.add(
          callers.submit(() -> {
            callerThreads.add(Thread.currentThread());
            ready.countDown();
            awaitUninterruptibly(go);
            pastStart.countDown();
            outcomes.add(
              loadOutcome(sf, "k", () -> {
                gate.arriveAndWait("leader-running");
                return body.get();
              })
            );
          })
        );
      }
      assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
      go.countDown();
      assertThat(pastStart.await(5, TimeUnit.SECONDS)).isTrue();
      gate.awaitArrivals("leader-running", 1);
      Await.until(
        () -> callerThreads.size() == waiters && callerThreads.stream().allMatch(SingleFlightCoalescingTest::isParked)
      );
      gate.release("leader-running");
      for (Future<?> future : futures) {
        future.get(5, TimeUnit.SECONDS);
      }
      return outcomes;
    } finally {
      shutdownAndAwait(callers);
    }
  }

  private static CircuitBreakerRegistry registryOf(CircuitBreaker breaker) {
    CircuitBreakerRegistry registry = mock(CircuitBreakerRegistry.class);
    when(registry.breakerFor(anyString())).thenReturn(breaker);
    when(registry.isAnyDegraded()).thenAnswer(invocation -> breaker.isDegraded());
    when(registry.isDegraded(anyString())).thenAnswer(invocation -> breaker.isDegraded());
    return registry;
  }

  private static SingleFlight newFlight(
    int maxSize,
    int ttlSec,
    int timeoutMillis,
    java.util.concurrent.Executor executor,
    CircuitBreakerRegistry registry
  ) {
    return new SingleFlight(maxSize, ttlSec, timeoutMillis, executor, Runnable::run, registry);
  }

  private static <T> LoaderOutcome<T> loadOutcome(SingleFlight sf, String key, Supplier<T> reader) {
    return sf.load(key, reader, false, value -> {});
  }

  private static <T> LoaderOutcome<T> loadOutcomeCallerRuns(SingleFlight sf, String key, Supplier<T> reader) {
    return sf.load(key, reader, true, value -> {});
  }

  private static <T> Map<String, Optional<T>> loadAll(SingleFlight sf, List<String> keys, Function<String, T> fn) {
    Map<String, java.util.concurrent.CompletableFuture<LoaderOutcome<T>>> futures = new LinkedHashMap<>();
    for (String key : keys) {
      futures.computeIfAbsent(key, k -> sf.loadAsync(k, () -> fn.apply(k), value -> {}));
    }
    Map<String, Optional<T>> out = new LinkedHashMap<>();
    futures.forEach((k, future) -> {
      LoaderOutcome<T> outcome = future.join();
      out.put(k, outcome.status() == LoadStatus.LOADED ? Optional.of(outcome.value()) : Optional.empty());
    });
    return out;
  }

  private static boolean isParked(@Nullable Thread thread) {
    if (thread == null) {
      return false;
    }
    Thread.State state = thread.getState();
    return state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING;
  }

  private static void awaitUninterruptibly(CountDownLatch latch) {
    boolean interrupted = false;
    try {
      for (;;) {
        try {
          latch.await();
          return;
        } catch (InterruptedException e) {
          interrupted = true;
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private static void shutdownAndAwait(ExecutorService pool) {
    pool.shutdownNow();
    try {
      pool.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
