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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoadStatus;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoaderOutcome;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.testkit.sync.RecordingExecutor;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * Tests for {@link SingleFlight} failure classification, eviction and reload semantics, breaker
 * suppression, submission failure cleanup, and backlog high-water logging.
 */
@ZetaContractTest
class SingleFlightFailureAndReloadTest {

  private CircuitBreaker disabledBreaker;
  private SingleFlight singleFlight;
  private RecordingExecutor executor;

  @BeforeEach
  void setUp() {
    executor = RecordingExecutor.direct();
    disabledBreaker = new CircuitBreaker(new ZetaCircuitBreakerProperties());
    singleFlight = newFlight(1000, 10, 5000, executor, registryOf(disabledBreaker));
  }

  @AfterEach
  void tearDown() {
    singleFlight.close();
    executor.close();
  }

  @Test
  void loadOutcome_shouldCaptureSupplierException() {
    LoaderOutcome<String> outcome = loadOutcome(singleFlight, "key", () -> {
      throw new RuntimeException("fail");
    });
    assertThat(outcome.status()).isEqualTo(LoadStatus.FAILED);
    assertThat(outcome.cause()).isInstanceOf(RuntimeException.class).hasMessage("fail");
  }

  @Test
  void loadOutcome_shouldReturnSourceEmptyOnNullSupplier() {
    LoaderOutcome<String> result = loadOutcome(singleFlight, "key", () -> null);
    assertThat(result.status()).isEqualTo(LoadStatus.SOURCE_EMPTY);
  }

  @Test
  void loadIsolated_whenReaderThrows_shouldSettleTheBreakerOnce() {
    CircuitBreaker breaker = mock(CircuitBreaker.class);
    when(breaker.tryAcquireStamp()).thenReturn(CircuitBreaker.INITIAL_GENERATION);
    SingleFlight flight = newFlight(1000, 10, 5000, executor, registryOf(breaker));
    try {
      LoaderOutcome<String> outcome = flight.loadIsolated("k", () -> {
        throw new IllegalStateException("reader failed");
      });

      assertThat(outcome.status()).isEqualTo(LoadStatus.FAILED);
      verify(breaker, times(0)).onSuccess(anyLong());
      verify(breaker, times(1)).onFailure(any(Throwable.class), eq(CircuitBreaker.INITIAL_GENERATION));
    } finally {
      flight.close();
    }
  }

  @Test
  void loadOutcomeCallerRuns_shouldEvictFailureForRetry() {
    AtomicInteger calls = new AtomicInteger();

    LoaderOutcome<String> failed = loadOutcomeCallerRuns(singleFlight, "key", () -> {
      calls.incrementAndGet();
      throw new IllegalStateException("boom");
    });
    assertThat(failed.status()).isEqualTo(LoadStatus.FAILED);
    assertThat(failed.cause()).isInstanceOf(IllegalStateException.class);

    LoaderOutcome<String> retry = loadOutcomeCallerRuns(singleFlight, "key", () -> {
      calls.incrementAndGet();
      return "ok";
    });
    assertThat(retry.status()).isEqualTo(LoadStatus.LOADED);
    assertThat(retry.value()).isEqualTo("ok");
    assertThat(calls).hasValue(2);
  }

  @Test
  void load_afterSettled_shouldAllowNewLoadImmediately() {
    AtomicInteger calls = new AtomicInteger();

    assertThat(loadOutcome(singleFlight, "key", () -> "first-" + calls.incrementAndGet()).value()).isEqualTo("first-1");
    assertThat(loadOutcome(singleFlight, "key", () -> "second-" + calls.incrementAndGet()).value()).isEqualTo(
      "second-2"
    );
    assertThat(calls).hasValue(2);
  }

  @Test
  void estimatedInFlightSize_shouldReturnZeroAfterFailure() {
    loadOutcome(singleFlight, "to-evict", () -> {
      throw new RuntimeException("fail");
    });
    assertThat(singleFlight.estimatedInFlightSize()).isZero();
  }

  @Test
  void load_afterException_shouldRetryAndSucceed() {
    loadOutcome(singleFlight, "retry-key", () -> {
      throw new RuntimeException("first-fail");
    });

    LoaderOutcome<String> result = loadOutcome(singleFlight, "retry-key", () -> "success");
    assertThat(result.value()).isEqualTo("success");
  }

  @Test
  void loadOutcome_withInterruptedExceptionCause_shouldCaptureFailureAndAllowRetry() {
    LoaderOutcome<String> outcome = loadOutcome(singleFlight, "interrupt-key", () -> {
      throw new RuntimeException(new InterruptedException("simulated"));
    });
    assertThat(outcome.status()).isEqualTo(LoadStatus.FAILED);
    assertThat(outcome.cause()).hasCauseInstanceOf(InterruptedException.class);

    LoaderOutcome<String> retry = loadOutcome(singleFlight, "interrupt-key", () -> "success");
    assertThat(retry.value()).isEqualTo("success");
  }

  @Test
  void loadOutcome_withErrorCause_shouldCaptureError() {
    LoaderOutcome<String> outcome = loadOutcome(singleFlight, "error-key", () -> {
      throw new Error("simulated-error");
    });
    assertThat(outcome.status()).isEqualTo(LoadStatus.FAILED);
    assertThat(outcome.cause()).isInstanceOf(Error.class).hasMessage("simulated-error");
  }

  @Test
  void load_whenBreakerOpen_shouldReturnSuppressedBreaker() {
    CircuitBreaker breaker = openBreaker();
    SingleFlight sf = newFlight(1000, 10, 5000, executor, registryOf(breaker));
    try {
      assertThat(loadOutcome(sf, "key", () -> "val").status()).isEqualTo(LoadStatus.SUPPRESSED_BREAKER);
      assertThat(sf.isBreakerDegraded()).isTrue();
    } finally {
      sf.close();
    }
  }

  @Test
  void loadCollection_whenBreakerOpen_shouldReturnEmptyAndSuppressedBreaker() {
    CircuitBreaker breaker = openBreaker();
    SingleFlight sf = newFlight(1000, 10, 5000, executor, registryOf(breaker));
    try {
      Map<String, Optional<String>> view = loadAll(sf, List.of("x", "y"), key -> "val");
      assertThat(view).hasSize(2).containsEntry("x", Optional.empty()).containsEntry("y", Optional.empty());
      assertThat(sf.isBreakerDegraded()).isTrue();

      Map<String, LoaderOutcome<String>> outcomes = loadOutcomes(sf, List.of("x", "y"), key -> {
        throw new AssertionError("reader must not be called");
      });
      assertThat(outcomes)
        .hasSize(2)
        .allSatisfy((key, outcome) -> assertThat(outcome.status()).isEqualTo(LoadStatus.SUPPRESSED_BREAKER));
    } finally {
      sf.close();
    }
  }

  @Test
  void loadCollection_onReaderException_shouldReturnEmptyForFailingKeyOnly() {
    Map<String, Optional<String>> single = loadAll(singleFlight, List.of("fail-key"), key -> {
      throw new RuntimeException("batch-fail");
    });
    assertThat(single).hasSize(1).containsEntry("fail-key", Optional.empty());

    Map<String, Optional<String>> mixed = loadAll(singleFlight, List.of("a", "fail", "c"), key -> {
      if ("fail".equals(key)) {
        throw new RuntimeException("intentional failure");
      }
      return "val-" + key;
    });
    assertThat(mixed)
      .hasSize(3)
      .containsEntry("a", Optional.of("val-a"))
      .containsEntry("fail", Optional.empty())
      .containsEntry("c", Optional.of("val-c"));
  }

  @Test
  void loadCollection_readerFailure_shouldPropagateAndAllowRetry() {
    assertThatThrownBy(() ->
      failFast(
        loadOutcomes(singleFlight, List.of("a", "fail", "c"), key -> {
          if ("fail".equals(key)) {
            throw new RuntimeException("intentional failure");
          }
          return "val-" + key;
        })
      )
    )
      .isInstanceOf(RuntimeException.class)
      .hasMessage("intentional failure");

    Map<String, Optional<String>> retry = loadAll(singleFlight, List.of("fail"), key -> "recovered-" + key);
    assertThat(retry).containsEntry("fail", Optional.of("recovered-fail"));
  }

  @Test
  void loadOutcome_executorThrowsUnexpectedRuntimeException_shouldReleaseTheProbeStamp() {
    CircuitBreaker breaker = mock(CircuitBreaker.class);
    when(breaker.tryAcquireStamp()).thenReturn(5L);
    Executor hostile = task -> {
      throw new IllegalStateException("pool is shutting down");
    };
    SingleFlight flight = newFlight(1000, 10, 5000, hostile, registryOf(breaker));
    try {
      assertThatThrownBy(() -> loadOutcome(flight, "k", () -> "v")).isInstanceOf(IllegalStateException.class);

      verify(breaker).onAbandoned(5L);
      verify(breaker, times(0)).onSuccess(anyLong());
      verify(breaker, times(0)).onFailure(any(), anyLong());
    } finally {
      flight.close();
    }
  }

  @Test
  void loadOutcome_admissionCrossingHighWater_shouldLogOnTheCrossingLoad() throws Exception {
    int maxSize = 5;
    ExecutorService callers = Executors.newFixedThreadPool(maxSize - 1);
    ExecutorService pool = Executors.newFixedThreadPool(maxSize);
    CollectingAppender appender = new CollectingAppender();
    Logger logger = ((LoggerContext) LoggerFactory.getILoggerFactory()).getLogger(SingleFlight.class);
    Level originalLevel = logger.getLevel();
    logger.setLevel(Level.DEBUG);
    appender.start();
    logger.addAppender(appender);
    SingleFlight flight = newFlight(maxSize, 10, 60000, pool, registryOf(disabledBreaker));
    List<Future<?>> pending = new ArrayList<>(maxSize - 1);
    try (RaceGate gate = new RaceGate()) {
      for (int i = 0; i < maxSize - 1; i++) {
        String key = "pending-" + i;
        pending.add(
          callers.submit(() ->
            loadOutcome(flight, key, () -> {
              gate.arriveAndWait("backlog");
              return "v";
            })
          )
        );
      }
      gate.awaitArrivals("backlog", maxSize - 1);

      loadOutcome(flight, "crossing", () -> "v");

      long hits = appender.events
        .stream()
        .filter(e -> e.getLevel() == Level.DEBUG)
        .filter(e -> e.getFormattedMessage().contains("in-flight queue is high"))
        .count();
      assertThat(hits).isEqualTo(1L);

      gate.release("backlog");
      for (Future<?> future : pending) {
        future.get(5, TimeUnit.SECONDS);
      }
    } finally {
      flight.close();
      logger.detachAppender(appender);
      logger.setLevel(originalLevel);
      appender.stop();
      shutdownAndAwait(callers);
      shutdownAndAwait(pool);
    }
  }

  private static CircuitBreaker openBreaker() {
    ZetaCircuitBreakerProperties cfg = new ZetaCircuitBreakerProperties();
    cfg.setEnabled(true);
    cfg.setFailThreshold(0.1);
    cfg.setMinRequests(1);
    CircuitBreaker breaker = new CircuitBreaker(cfg);
    breaker.onFailure(new RuntimeException("trip"), breaker.tryAcquireStamp());
    return breaker;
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
    Function<String, T> fn
  ) {
    Map<String, java.util.concurrent.CompletableFuture<LoaderOutcome<T>>> futures = new LinkedHashMap<>();
    for (String key : keys) {
      futures.computeIfAbsent(key, k -> sf.loadAsync(k, () -> fn.apply(k), value -> {}));
    }
    Map<String, LoaderOutcome<T>> out = new LinkedHashMap<>();
    futures.forEach((k, future) -> out.put(k, future.join()));
    return out;
  }

  private static <T> Map<String, Optional<T>> loadAll(SingleFlight sf, List<String> keys, Function<String, T> fn) {
    Map<String, Optional<T>> out = new LinkedHashMap<>();
    loadOutcomes(sf, keys, fn).forEach((k, o) ->
      out.put(k, o.status() == LoadStatus.LOADED ? Optional.of(o.value()) : Optional.empty())
    );
    return out;
  }

  private static void failFast(Map<String, LoaderOutcome<String>> outcomes) {
    for (LoaderOutcome<String> outcome : outcomes.values()) {
      if (outcome.status() != LoadStatus.FAILED) {
        continue;
      }
      Throwable cause = outcome.cause();
      if (cause instanceof RuntimeException runtime) {
        throw runtime;
      }
      if (cause instanceof Error error) {
        throw error;
      }
      throw new CompletionException(cause);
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

  private static final class CollectingAppender extends AppenderBase<ILoggingEvent> {

    private final ConcurrentLinkedQueue<ILoggingEvent> events = new ConcurrentLinkedQueue<>();

    @Override
    protected void append(ILoggingEvent eventObject) {
      events.add(eventObject);
    }
  }
}
