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
package io.github.hyshmily.zeta.testkit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

/** Verifies barrier coordination, timeout reporting, blocked assertions, and close semantics of {@link RaceGate}. */
@ZetaUnitTest
class RaceGateTest {

  @Test
  void coordinatesArrivalAndRelease() throws Exception {
    ExecutorService pool = Executors.newSingleThreadExecutor();
    AtomicBoolean passed = new AtomicBoolean();
    try (RaceGate gate = new RaceGate()) {
      Future<?> worker = pool.submit(() -> {
        gate.arriveAndWait("step");
        passed.set(true);
      });
      gate.awaitArrivals("step", 1, Duration.ofSeconds(2));
      assertThat(gate.arrivals("step")).isEqualTo(1);
      assertThat(passed).isFalse();
      gate.assertBlocked(worker, Duration.ofMillis(40));

      gate.release("step");
      worker.get(2, TimeUnit.SECONDS);
      assertThat(passed).isTrue();
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void releaseBeforeArrivalDoesNotBlock() {
    try (RaceGate gate = new RaceGate()) {
      gate.release("pre-opened");
      gate.arriveAndWait("pre-opened", Duration.ofMillis(200));
      assertThat(gate.arrivals("pre-opened")).isEqualTo(1);
    }
  }

  @Test
  void timesOutWhenUnreleasedOrUnderArrived() {
    try (RaceGate gate = new RaceGate()) {
      assertThatThrownBy(() -> gate.arriveAndWait("stuck", Duration.ofMillis(30)))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("stuck");
      assertThatThrownBy(() -> gate.awaitArrivals("missing", 2, Duration.ofMillis(30)))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("missing");
    }
  }

  @Test
  void closeReleasesBlockedWaitersAndFutureArrivals() throws Exception {
    ExecutorService pool = Executors.newSingleThreadExecutor();
    RaceGate gate = new RaceGate();
    try {
      Future<?> worker = pool.submit(() -> gate.arriveAndWait("closing", Duration.ofSeconds(5)));
      gate.awaitArrivals("closing", 1, Duration.ofSeconds(2));
      gate.close();
      worker.get(2, TimeUnit.SECONDS);
      gate.arriveAndWait("after-close", Duration.ofMillis(200));
      assertThat(gate.arrivals("after-close")).isEqualTo(1);
    } finally {
      gate.close();
      pool.shutdownNow();
    }
  }
}
