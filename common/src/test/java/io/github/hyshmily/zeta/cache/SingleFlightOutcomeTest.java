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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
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
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/**
 * Tests for the explicit {@link LoaderOutcome} load paths: every terminal state of the dedup
 * execution maps to exactly one {@link LoadStatus}.
 */
@ZetaUnitTest
class SingleFlightOutcomeTest {

  private static SingleFlight directFlight() {
    return new SingleFlight(1000, 10, 5000, Runnable::run, Runnable::run, disabledRegistry());
  }

  private static CircuitBreakerRegistry disabledRegistry() {
    return registryOf(new CircuitBreaker(new ZetaCircuitBreakerProperties()));
  }

  private static CircuitBreakerRegistry registryOf(CircuitBreaker breaker) {
    CircuitBreakerRegistry registry = mock(CircuitBreakerRegistry.class);
    when(registry.breakerFor(anyString())).thenReturn(breaker);
    return registry;
  }

  private static <T> LoaderOutcome<T> loadOutcome(SingleFlight sf, String key, Supplier<T> reader) {
    return sf.load(key, reader, false, value -> {});
  }

  private static <T> Map<String, LoaderOutcome<T>> loadOutcomes(
    SingleFlight sf,
    Iterable<String> keys,
    Function<String, T> reader
  ) {
    Map<String, CompletableFuture<LoaderOutcome<T>>> futures = new LinkedHashMap<>();
    for (String key : keys) {
      futures.computeIfAbsent(key, k -> sf.loadAsync(k, () -> reader.apply(k), value -> {}));
    }
    Map<String, LoaderOutcome<T>> out = new LinkedHashMap<>();
    futures.forEach((k, future) -> out.put(k, future.join()));
    return out;
  }

  @Test
  void loadOutcome_loadedAndSourceEmpty() {
    SingleFlight sf = directFlight();
    try {
      LoaderOutcome<String> loaded = loadOutcome(sf, "k1", () -> "v");
      assertThat(loaded.status()).isEqualTo(LoadStatus.LOADED);
      assertThat(loaded.value()).isEqualTo("v");

      LoaderOutcome<String> empty = loadOutcome(sf, "k2", () -> null);
      assertThat(empty.status()).isEqualTo(LoadStatus.SOURCE_EMPTY);
      assertThat(empty.value()).isNull();
    } finally {
      sf.close();
    }
  }

  @Test
  void loadOutcome_readerFailure_isFailedWithCause() {
    SingleFlight sf = directFlight();
    try {
      IllegalStateException boom = new IllegalStateException("boom");
      LoaderOutcome<String> outcome = loadOutcome(sf, "k", () -> {
        throw boom;
      });
      assertThat(outcome.status()).isEqualTo(LoadStatus.FAILED);
      assertThat(outcome.cause()).isSameAs(boom);
    } finally {
      sf.close();
    }
  }

  @Test
  void loadOutcome_readerRejectedExecution_isFailedNotSuppressed() {
    SingleFlight sf = directFlight();
    try {
      RejectedExecutionException rejected = new RejectedExecutionException("reader pool saturated");
      LoaderOutcome<String> outcome = loadOutcome(sf, "k", () -> {
        throw rejected;
      });
      assertThat(outcome.status()).isEqualTo(LoadStatus.FAILED);
      assertThat(outcome.cause()).isSameAs(rejected);
    } finally {
      sf.close();
    }
  }

  @Test
  void loadOutcome_readerTimeout_isFailedNotSuppressed() {
    SingleFlight sf = directFlight();
    try {
      TimeoutException timeout = new TimeoutException("downstream");
      LoaderOutcome<String> outcome = loadOutcome(sf, "k", () -> {
        throw new CompletionException(timeout);
      });
      assertThat(outcome.status()).isEqualTo(LoadStatus.FAILED);
      assertThat(outcome.cause()).isSameAs(timeout);
    } finally {
      sf.close();
    }
  }

  @Test
  void loadOutcome_breakerOpen_isSuppressedBreakerWithoutRunningReader() {
    CircuitBreaker openBreaker = mock(CircuitBreaker.class);
    when(openBreaker.tryAcquireStamp()).thenReturn(CircuitBreaker.STAMP_REJECTED);
    when(openBreaker.isOpen()).thenReturn(true);
    SingleFlight sf = new SingleFlight(1000, 10, 5000, Runnable::run, Runnable::run, registryOf(openBreaker));
    try {
      LoaderOutcome<String> outcome = loadOutcome(sf, "k", () -> {
        throw new AssertionError("reader must not run under an open breaker");
      });
      assertThat(outcome.status()).isEqualTo(LoadStatus.SUPPRESSED_BREAKER);
    } finally {
      sf.close();
    }
  }

  @Test
  void loadOutcome_breakerRejectsWhileCloseRuns_doesNotThrow() {
    CircuitBreaker openBreaker = mock(CircuitBreaker.class);
    AtomicReference<SingleFlight> flight = new AtomicReference<>();
    when(openBreaker.tryAcquireStamp()).thenAnswer(inv -> {
      flight.get().close();
      return CircuitBreaker.STAMP_REJECTED;
    });
    SingleFlight sf = new SingleFlight(1000, 10, 5000, Runnable::run, Runnable::run, registryOf(openBreaker));
    try {
      flight.set(sf);
      LoaderOutcome<String> outcome = loadOutcome(sf, "k", () -> {
        throw new AssertionError("reader must not run after close");
      });
      assertThat(outcome.status()).isEqualTo(LoadStatus.SUPPRESSED_BREAKER);
    } finally {
      sf.close();
    }
  }

  @Test
  void loadIsolated_runsInlineWithoutPublishingAFlight() {
    SingleFlight sf = directFlight();
    try {
      LoaderOutcome<String> outcome = sf.loadIsolated("k", () -> "v");
      assertThat(outcome.status()).isEqualTo(LoadStatus.LOADED);
      assertThat(outcome.value()).isEqualTo("v");
      assertThat(sf.estimatedInFlightSize()).isZero();
    } finally {
      sf.close();
    }
  }

  @Test
  void loadIsolated_rejectedProbe_isSuppressedBreakerWithoutRunningReader() {
    CircuitBreaker openBreaker = mock(CircuitBreaker.class);
    when(openBreaker.tryAcquireStamp()).thenReturn(CircuitBreaker.STAMP_REJECTED);
    SingleFlight sf = new SingleFlight(1000, 10, 5000, Runnable::run, Runnable::run, registryOf(openBreaker));
    try {
      LoaderOutcome<String> outcome = sf.loadIsolated("k", () -> {
        throw new AssertionError("reader must not run under an open breaker");
      });
      assertThat(outcome.status()).isEqualTo(LoadStatus.SUPPRESSED_BREAKER);
    } finally {
      sf.close();
    }
  }

  @Test
  void loadOutcome_executorReject_isSuppressedExecutor() {
    Executor rejecting = command -> {
      throw new RejectedExecutionException("saturated");
    };
    SingleFlight sf = new SingleFlight(1000, 10, 5000, rejecting, Runnable::run, disabledRegistry());
    try {
      LoaderOutcome<String> outcome = loadOutcome(sf, "k", () -> "v");
      assertThat(outcome.status()).isEqualTo(LoadStatus.SUPPRESSED_EXECUTOR);
    } finally {
      sf.close();
    }
  }

  @Test
  void loadOutcome_timeout_isSuppressedTimeout() {
    ExecutorService async = Executors.newCachedThreadPool();
    SingleFlight sf = new SingleFlight(1000, 10, 1000, async, Runnable::run, disabledRegistry());
    try (RaceGate gate = new RaceGate()) {
      LoaderOutcome<String> outcome = loadOutcome(sf, "k", () -> {
        gate.arriveAndWait("slow-reader");
        return "too-late";
      });

      assertThat(outcome.status()).isEqualTo(LoadStatus.SUPPRESSED_TIMEOUT);
      assertThat(sf.loadTimeoutCount()).isEqualTo(1L);
    } finally {
      sf.close();
      async.shutdownNow();
    }
  }

  @Test
  void loadOutcome_batch_reportsPerKeyWithoutThrowing() {
    SingleFlight sf = directFlight();
    try {
      Map<String, LoaderOutcome<String>> outcomes = loadOutcomes(sf, List.of("a", "b", "c"), key -> {
        if (key.equals("b")) {
          throw new IllegalStateException("boom");
        }
        return key.equals("a") ? "v" : null;
      });

      assertThat(outcomes.get("a").status()).isEqualTo(LoadStatus.LOADED);
      assertThat(outcomes.get("b").status()).isEqualTo(LoadStatus.FAILED);
      assertThat(outcomes.get("b").cause()).isInstanceOf(IllegalStateException.class);
      assertThat(outcomes.get("c").status()).isEqualTo(LoadStatus.SOURCE_EMPTY);
    } finally {
      sf.close();
    }
  }

  @Test
  void loadOutcome_batch_breakerOpen_suppressesEveryKey() {
    CircuitBreaker openBreaker = mock(CircuitBreaker.class);
    when(openBreaker.tryAcquireStamp()).thenReturn(CircuitBreaker.STAMP_REJECTED);
    when(openBreaker.isOpen()).thenReturn(true);
    SingleFlight sf = new SingleFlight(1000, 10, 5000, Runnable::run, Runnable::run, registryOf(openBreaker));
    try {
      Map<String, LoaderOutcome<String>> outcomes = loadOutcomes(sf, List.of("a", "b"), k -> "v");
      assertThat(outcomes.values()).allMatch(o -> o.status() == LoadStatus.SUPPRESSED_BREAKER);
    } finally {
      sf.close();
    }
  }

  @Test
  void loadOutcome_batchFailure_carriesFirstFailedCause() {
    SingleFlight sf = directFlight();
    try {
      Map<String, LoaderOutcome<String>> outcomes = loadOutcomes(sf, List.of("a", "b"), k -> {
        if (k.equals("a")) {
          throw new IllegalStateException("boom");
        }
        return "v";
      });
      assertThat(outcomes.get("a").status()).isEqualTo(LoadStatus.FAILED);
      assertThat(outcomes.get("a").cause()).hasMessage("boom");
      assertThat(outcomes.get("b").status()).isEqualTo(LoadStatus.LOADED);
    } finally {
      sf.close();
    }
  }

  @Test
  void outcome_invariants_rejectBadCombinations() {
    assertThatThrownBy(() -> LoaderOutcome.loaded(null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> LoaderOutcome.failed(null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> LoaderOutcome.suppressed(LoadStatus.LOADED)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new LoaderOutcome<>("v", LoadStatus.FAILED, null)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> new LoaderOutcome<>("v", LoadStatus.FAILED, new RuntimeException("boom"))).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThat(LoadStatus.SUPPRESSED_BREAKER.isSuppressed()).isTrue();
    assertThat(LoadStatus.FAILED.isSuppressed()).isFalse();
    assertThat(LoaderOutcome.suppressed(LoadStatus.SUPPRESSED_TIMEOUT).status()).isEqualTo(
      LoadStatus.SUPPRESSED_TIMEOUT
    );
  }

  @Test
  void loadOutcome_duplicateKeys_electExactlyOnce() {
    CircuitBreaker breaker = mock(CircuitBreaker.class);
    when(breaker.tryAcquireStamp()).thenReturn(1L);
    SingleFlight sf = new SingleFlight(1000, 10, 5000, Runnable::run, Runnable::run, registryOf(breaker));
    try {
      AtomicInteger readerCalls = new AtomicInteger();
      Map<String, LoaderOutcome<String>> outcomes = loadOutcomes(
        sf,
        List.of("dup", "dup", "dup"),
        k -> "v" + readerCalls.incrementAndGet()
      );

      assertThat(outcomes).containsOnlyKeys("dup");
      assertThat(outcomes.get("dup").status()).isEqualTo(LoadStatus.LOADED);
      assertThat(outcomes.get("dup").value()).isEqualTo("v1");
      assertThat(readerCalls).hasValue(1);
      verify(breaker, times(1)).tryAcquireStamp();
      verify(breaker, times(1)).onSuccess(1L);
      verify(breaker, never()).onFailure(any(Throwable.class), anyLong());
      verify(breaker, never()).onAbandoned(anyLong());
    } finally {
      sf.close();
    }
  }
}
