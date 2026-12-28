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

import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoadStatus;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoaderOutcome;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/** Edge-case tests for {@link SingleFlight} async stage and batch stage error/close paths. */
@ZetaUnitTest
class SingleFlightStageEdgeTest {

  private static SingleFlight newFlight() {
    ZetaCircuitBreakerProperties cfg = new ZetaCircuitBreakerProperties();
    cfg.setEnabled(false);
    return new SingleFlight(100, 10, 5_000, Runnable::run, Runnable::run, new CircuitBreakerRegistry(cfg, 16, null));
  }

  @Test
  void loadStageAsyncHandlesNullStageSyncThrowErrorAndClosedState() {
    SingleFlight flight = newFlight();
    try {
      LoaderOutcome<String> nullStage = flight.<String>loadStageAsync("null-k", () -> null, value -> {}).join();
      assertThat(nullStage.status()).isEqualTo(LoadStatus.SOURCE_EMPTY);

      LoaderOutcome<String> syncThrow = flight
        .<String>loadStageAsync(
          "err-k",
          () -> {
            throw new IllegalStateException("stage boom");
          },
          value -> {}
        )
        .join();
      assertThat(syncThrow.status()).isEqualTo(LoadStatus.FAILED);
      assertThat(syncThrow.cause()).isInstanceOf(IllegalStateException.class);

      assertThatThrownBy(() ->
        flight.loadStageAsync(
          "fatal-k",
          () -> {
            throw new AssertionError("fatal stage");
          },
          value -> {}
        )
      ).isInstanceOf(AssertionError.class);

      flight.close();
      LoaderOutcome<String> closed = flight
        .loadStageAsync("after-close", () -> CompletableFuture.completedFuture("v"), value -> {})
        .join();
      assertThat(closed.status()).isEqualTo(LoadStatus.SUPPRESSED_EXECUTOR);
    } finally {
      flight.close();
    }
  }

  @Test
  void loadBatchStageAsyncHandlesEmptyNullStageSyncThrowErrorAndClosedState() {
    SingleFlight flight = newFlight();
    try {
      assertThat(
        flight.loadBatchStageAsync(List.of(), keys -> CompletableFuture.completedFuture(Map.of()), (k, v) -> {})
      ).isEmpty();

      Map<String, CompletableFuture<LoaderOutcome<String>>> nullBatch = flight.loadBatchStageAsync(
        List.of("b1", "b2"),
        keys -> null,
        (k, v) -> {}
      );
      assertThat(nullBatch.get("b1").join().status()).isEqualTo(LoadStatus.SOURCE_EMPTY);
      assertThat(nullBatch.get("b2").join().status()).isEqualTo(LoadStatus.SOURCE_EMPTY);

      Map<String, CompletableFuture<LoaderOutcome<String>>> thrown = flight.loadBatchStageAsync(
        List.of("e1", "e2"),
        keys -> {
          throw new IllegalStateException("batch stage boom");
        },
        (k, v) -> {}
      );
      assertThat(thrown.get("e1").join().status()).isEqualTo(LoadStatus.FAILED);
      assertThat(thrown.get("e2").join().status()).isEqualTo(LoadStatus.FAILED);

      assertThatThrownBy(() ->
        flight.loadBatchStageAsync(
          List.of("f1"),
          keys -> {
            throw new AssertionError("fatal batch");
          },
          (k, v) -> {}
        )
      ).isInstanceOf(AssertionError.class);

      flight.close();
      Map<String, CompletableFuture<LoaderOutcome<String>>> closed = flight.loadBatchStageAsync(
        List.of("c1"),
        keys -> CompletableFuture.completedFuture(Map.of("c1", "v")),
        (k, v) -> {}
      );
      assertThat(closed.get("c1").join().status()).isEqualTo(LoadStatus.SUPPRESSED_EXECUTOR);
    } finally {
      flight.close();
    }
  }
}
