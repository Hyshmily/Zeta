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

import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoadStatus;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoaderOutcome;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.testkit.sync.RecordingExecutor;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Tests for {@link SingleFlight} execution timeout budgets, interrupt isolation on reused threads
 * and followers, nested reader timeouts, and {@code close()} draining.
 */
@ZetaUnitTest
class SingleFlightTimeoutAndCancelTest {

  private CircuitBreaker disabledBreaker;
  private ExecutorService executor;

  @BeforeEach
  void setUp() {
    executor = Executors.newCachedThreadPool();
    disabledBreaker = new CircuitBreaker(new ZetaCircuitBreakerProperties());
  }

  @AfterEach
  void tearDown() {
    shutdownAndAwait(executor);
  }

  @Test
  void load_withTimeout_shouldReturnSuppressedTimeout() {
    SingleFlight shortTimeout = newFlight(1000, 10, 1000, executor, registryOf(disabledBreaker));
    CountDownLatch block = new CountDownLatch(1);
    try {
      LoaderOutcome<String> result = loadOutcome(shortTimeout, "timeout-key", () -> {
        awaitInterruptibly(block);
        return "too-late";
      });

      assertThat(result.status()).isEqualTo(LoadStatus.SUPPRESSED_TIMEOUT);
      assertThat(shortTimeout.loadTimeoutCount()).isEqualTo(1L);
    } finally {
      block.countDown();
      shortTimeout.close();
    }
  }

  @Test
  void timeoutInterrupt_shouldNotPoisonReusedPoolThread() throws Exception {
    ExecutorService singleThread = Executors.newSingleThreadExecutor();
    SingleFlight shortTimeout = newFlight(1000, 10, 1000, singleThread, registryOf(disabledBreaker));
    AtomicBoolean taskBInterrupted = new AtomicBoolean(true);
    CountDownLatch slowTaskDone = new CountDownLatch(1);
    CountDownLatch block = new CountDownLatch(1);
    try {
      LoaderOutcome<String> outcome = loadOutcome(shortTimeout, "poison-key", () -> {
        try {
          block.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        } finally {
          slowTaskDone.countDown();
        }
        return "too-late";
      });
      assertThat(outcome.status()).isEqualTo(LoadStatus.SUPPRESSED_TIMEOUT);
      assertThat(slowTaskDone.await(5, TimeUnit.SECONDS)).isTrue();

      // FIFO ordering guarantees Task B runs strictly after Task A's exit-time interrupt clearing.
      Future<?> taskB = singleThread.submit(() -> taskBInterrupted.set(Thread.currentThread().isInterrupted()));
      taskB.get(5, TimeUnit.SECONDS);
      assertThat(taskBInterrupted).isFalse();
    } finally {
      block.countDown();
      shortTimeout.close();
      shutdownAndAwait(singleThread);
    }
  }

  @Test
  void load_afterTimeout_shouldRetrySupplier() {
    SingleFlight shortTimeout = newFlight(1000, 10, 1000, executor, registryOf(disabledBreaker));
    CountDownLatch block = new CountDownLatch(1);
    try {
      LoaderOutcome<String> first = loadOutcome(shortTimeout, "slow-key", () -> {
        awaitInterruptibly(block);
        return "slow-value";
      });
      assertThat(first.status()).isEqualTo(LoadStatus.SUPPRESSED_TIMEOUT);

      block.countDown();
      LoaderOutcome<String> retry = loadOutcome(shortTimeout, "slow-key", () -> "fast-value");
      assertThat(retry.status()).isEqualTo(LoadStatus.LOADED);
      assertThat(retry.value()).isEqualTo("fast-value");
    } finally {
      block.countDown();
      shortTimeout.close();
    }
  }

  @Test
  void loadCollection_timeout_shouldResolveTimeoutAndRetry() {
    SingleFlight shortTimeout = newFlight(1000, 10, 1000, executor, registryOf(disabledBreaker));
    CountDownLatch slowReader = new CountDownLatch(1);
    try {
      Map<String, LoaderOutcome<String>> outcomes = loadOutcomes(shortTimeout, List.of("slow", "fast"), key -> {
        if ("slow".equals(key)) {
          awaitUninterruptibly(slowReader);
        }
        return "val-" + key;
      });

      assertThat(outcomes.get("slow").status()).isEqualTo(LoadStatus.SUPPRESSED_TIMEOUT);
      assertThat(outcomes.get("fast").status()).isEqualTo(LoadStatus.LOADED);

      slowReader.countDown();
      assertThat(loadOutcome(shortTimeout, "slow", () -> "recovered").value()).isEqualTo("recovered");
    } finally {
      slowReader.countDown();
      shortTimeout.close();
    }
  }

  /** Verifies that queue wait exceeding the timeout budget does not expire unstarted tasks. */
  @Test
  void loadOutcome_queuedPastTimeout_eachKeyGetsItsOwnExecutionTimeout() throws Exception {
    RecordingExecutor manual = RecordingExecutor.manual();
    SingleFlight shortTimeout = newFlight(1000, 10, 1000, manual, registryOf(disabledBreaker));
    Map<String, CompletableFuture<LoaderOutcome<String>>> futures = new LinkedHashMap<>();
    List<String> keys = List.of("queued-0", "queued-1", "queued-2");
    try {
      for (String key : keys) {
        futures.put(key, shortTimeout.loadAsync(key, () -> "v-" + key, v -> {}));
      }
      assertThat(manual.pendingCount()).isEqualTo(keys.size());

      new CountDownLatch(1).await(1_200L, TimeUnit.MILLISECONDS);
      assertThat(futures.values()).allMatch(future -> !future.isDone());

      manual.runAll();
      assertThat(futures).allSatisfy((key, future) -> {
        LoaderOutcome<String> outcome = future.join();
        assertThat(outcome.status()).as("key %s", key).isEqualTo(LoadStatus.LOADED);
        assertThat(outcome.value()).isEqualTo("v-" + key);
      });
      assertThat(shortTimeout.loadTimeoutCount()).isZero();
    } finally {
      shortTimeout.close();
      manual.close();
    }
  }

  @Test
  void close_completesQueuedLoadsAndReleasesWaiters() throws Exception {
    ExecutorService callers = Executors.newCachedThreadPool();
    ExecutorService pool = Executors.newFixedThreadPool(1);
    CountDownLatch submitted = new CountDownLatch(2);
    Executor counting = task -> {
      pool.execute(task);
      submitted.countDown();
    };
    SingleFlight flight = newFlight(1000, 10, 5000, counting, registryOf(disabledBreaker));
    try (RaceGate gate = new RaceGate()) {
      Future<LoaderOutcome<String>> first = callers.submit(() ->
        loadOutcome(flight, "busy", () -> {
          gate.arriveAndWait("busy-running");
          return "v";
        })
      );
      gate.awaitArrivals("busy-running", 1);

      Future<LoaderOutcome<String>> queued = callers.submit(() -> loadOutcome(flight, "queued", () -> "v"));
      assertThat(submitted.await(5, TimeUnit.SECONDS)).isTrue();

      flight.close();

      assertThat(queued.get(5, TimeUnit.SECONDS).status()).isEqualTo(LoadStatus.SUPPRESSED_EXECUTOR);
      gate.release("busy-running");
      first.get(5, TimeUnit.SECONDS);
    } finally {
      flight.close();
      shutdownAndAwait(callers);
      shutdownAndAwait(pool);
    }
  }

  @Test
  @Timeout(10)
  void aLeaderTaskThatStartsAfterCloseDoesNotCallTheReader() throws Exception {
    ExecutorService caller = Executors.newSingleThreadExecutor();
    AtomicInteger reads = new AtomicInteger();
    try (RaceGate gate = new RaceGate()) {
      Executor racing = task -> {
        gate.arriveAndWait("task-queued");
        task.run();
      };
      SingleFlight flight = newFlight(1000, 10, 5000, racing, registryOf(disabledBreaker));
      try {
        Future<LoaderOutcome<String>> pending = caller.submit(() ->
          loadOutcome(flight, "queued", () -> {
            reads.incrementAndGet();
            return "v";
          })
        );
        gate.awaitArrivals("task-queued", 1);

        flight.close();
        gate.release("task-queued");

        assertThat(pending.get(5, TimeUnit.SECONDS).status()).isEqualTo(LoadStatus.SUPPRESSED_EXECUTOR);
        assertThat(reads).hasValue(0);
      } finally {
        flight.close();
      }
    } finally {
      shutdownAndAwait(caller);
    }
  }

  @Test
  @Timeout(5)
  void close_suppressesBatchLoadsInsteadOfJoiningTheClosedSentinel() {
    SingleFlight flight = newFlight(1000, 10, 5000, RecordingExecutor.direct(), registryOf(disabledBreaker));
    flight.close();

    Map<String, LoaderOutcome<String>> outcomes = loadOutcomes(flight, List.of("a", "b"), key -> "v");

    assertThat(outcomes).allSatisfy((key, outcome) ->
      assertThat(outcome.status()).as("key %s", key).isEqualTo(LoadStatus.SUPPRESSED_EXECUTOR)
    );
  }

  @Test
  void interruptedLeaderDoesNotInterruptFollowers() throws Exception {
    SingleFlight flight = newFlight(1000, 10, 5000, RecordingExecutor.direct(), registryOf(disabledBreaker));
    ExecutorService followerPool = Executors.newSingleThreadExecutor();
    ExecutorService leaderPool = Executors.newSingleThreadExecutor();
    AtomicReference<Thread> followerThread = new AtomicReference<>();
    AtomicReference<Thread> leaderThread = new AtomicReference<>();
    AtomicBoolean followerFlag = new AtomicBoolean();
    AtomicBoolean leaderFlag = new AtomicBoolean();
    CountDownLatch enteredAwait = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    try (RaceGate gate = new RaceGate()) {
      Future<?> leader = leaderPool.submit(() -> {
        leaderThread.set(Thread.currentThread());
        loadOutcomeCallerRuns(flight, "k", () -> {
          gate.arriveAndWait("leader-in-reader");
          try {
            enteredAwait.countDown();
            release.await();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CompletionException(e);
          }
          return "never";
        });
        leaderFlag.set(Thread.currentThread().isInterrupted());
      });
      gate.awaitArrivals("leader-in-reader", 1);

      Future<?> follower = followerPool.submit(() -> {
        followerThread.set(Thread.currentThread());
        loadOutcomeCallerRuns(flight, "k", () -> "unused");
        followerFlag.set(Thread.currentThread().isInterrupted());
      });
      Await.until(() -> isParked(followerThread.get()));

      Thread leaderRef = leaderThread.get();
      assertThat(leaderRef).isNotNull();
      gate.release("leader-in-reader");
      assertThat(enteredAwait.await(5, TimeUnit.SECONDS)).isTrue();
      Await.until(() -> isParked(leaderRef));
      leaderRef.interrupt();
      release.countDown();

      leader.get(5, TimeUnit.SECONDS);
      follower.get(5, TimeUnit.SECONDS);
      assertThat(leaderFlag).isTrue();
      assertThat(followerFlag).isFalse();
    } finally {
      release.countDown();
      flight.close();
      shutdownAndAwait(leaderPool);
      shutdownAndAwait(followerPool);
    }
  }

  @Test
  void nestedReaderTimeoutIsAFailureNotABudgetTimeout() {
    SingleFlight flight = newFlight(1000, 10, 5000, RecordingExecutor.direct(), registryOf(disabledBreaker));
    try {
      LoaderOutcome<String> outcome = loadOutcome(flight, "k", () -> {
        throw new CompletionException(new ExecutionException(new TimeoutException("slow")));
      });

      assertThat(outcome.status()).isEqualTo(LoadStatus.FAILED);
      assertThat(flight.loadTimeoutCount()).isZero();
    } finally {
      flight.close();
    }
  }

  private static SingleFlight newFlight(
    int maxSize,
    int ttlSec,
    int timeoutMillis,
    Executor executor,
    CircuitBreakerRegistry registry
  ) {
    return new SingleFlight(maxSize, ttlSec, timeoutMillis, executor, Runnable::run, registry);
  }

  private static <T> LoaderOutcome<T> loadOutcome(SingleFlight sf, String key, java.util.function.Supplier<T> reader) {
    return sf.load(key, reader, false, value -> {});
  }

  private static <T> LoaderOutcome<T> loadOutcomeCallerRuns(
    SingleFlight sf,
    String key,
    java.util.function.Supplier<T> reader
  ) {
    return sf.load(key, reader, true, value -> {});
  }

  private static <T> Map<String, LoaderOutcome<T>> loadOutcomes(
    SingleFlight sf,
    List<String> keys,
    java.util.function.Function<String, T> fn
  ) {
    Map<String, CompletableFuture<LoaderOutcome<T>>> futures = new LinkedHashMap<>();
    for (String key : keys) {
      futures.computeIfAbsent(key, k -> sf.loadAsync(k, () -> fn.apply(k), value -> {}));
    }
    Map<String, LoaderOutcome<T>> out = new LinkedHashMap<>();
    futures.forEach((k, future) -> out.put(k, future.join()));
    return out;
  }

  private CircuitBreakerRegistry registryOf(CircuitBreaker breaker) {
    ZetaCircuitBreakerProperties cfg = new ZetaCircuitBreakerProperties();
    cfg.setEnabled(breaker != disabledBreaker);
    return new CircuitBreakerRegistry(cfg, 100, null);
  }

  private static boolean isParked(@Nullable Thread thread) {
    if (thread == null) {
      return false;
    }
    Thread.State state = thread.getState();
    return state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING;
  }

  private static void awaitInterruptibly(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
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
