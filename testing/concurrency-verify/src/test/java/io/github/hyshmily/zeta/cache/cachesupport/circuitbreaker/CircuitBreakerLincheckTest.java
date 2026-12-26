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
package io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker;

import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.testkit.junit.ZetaConcurrencyTest;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import org.jetbrains.lincheck.datastructures.IntGen;
import org.jetbrains.lincheck.datastructures.ModelCheckingOptions;
import org.jetbrains.lincheck.datastructures.Operation;
import org.jetbrains.lincheck.datastructures.Param;
import org.junit.jupiter.api.Test;

/**
 * Verifies linearizability of {@link CircuitBreaker} admission, settlement, abandonment, and state
 * probes under a frozen monotonic clock.
 */
@ZetaConcurrencyTest
public class CircuitBreakerLincheckTest {

  private static final long FROZEN_MS = 10_000L;
  private static final long[] STAMPS = {
    CircuitBreaker.INITIAL_GENERATION,
    CircuitBreaker.INITIAL_GENERATION + 1L,
    CircuitBreaker.INITIAL_GENERATION + 2L,
    CircuitBreaker.STAMP_PROBE_BIT | (CircuitBreaker.INITIAL_GENERATION + 1L),
    CircuitBreaker.STAMP_PROBE_BIT | (CircuitBreaker.INITIAL_GENERATION + 2L),
    CircuitBreaker.STAMP_PROBE_BIT | (CircuitBreaker.INITIAL_GENERATION + 3L),
  };

  private final CircuitBreaker breaker = new CircuitBreaker(config());

  private static ZetaCircuitBreakerProperties config() {
    ZetaCircuitBreakerProperties cfg = new ZetaCircuitBreakerProperties();
    cfg.setEnabled(true);
    cfg.setFailThreshold(0.5);
    cfg.setWindow(Duration.ofMillis(2_000L));
    cfg.setOpenDuration(Duration.ZERO);
    cfg.setMinRequests(2L);
    return cfg;
  }

  @Operation
  public long tryAcquireStamp() {
    return breaker.tryAcquireStamp();
  }

  @Operation
  public void onSuccess(@Param(gen = IntGen.class, conf = "0:5") int code) {
    breaker.onSuccess(STAMPS[code]);
  }

  @Operation
  public void onFailure(@Param(gen = IntGen.class, conf = "0:5") int code) {
    breaker.onFailure(null, STAMPS[code]);
  }

  @Operation
  public void onAbandoned(@Param(gen = IntGen.class, conf = "0:5") int code) {
    breaker.onAbandoned(STAMPS[code]);
  }

  @Operation
  public boolean isOpen() {
    return breaker.isOpen();
  }

  @Operation
  public boolean isDegraded() {
    return breaker.isDegraded();
  }

  @Test
  void linearizability() {
    TimeSource.freeze(FROZEN_MS, FROZEN_MS);
    try {
      new ModelCheckingOptions()
        .actorsBefore(1)
        .threads(2)
        .actorsPerThread(2)
        .actorsAfter(1)
        .iterations(30)
        .invocationsPerIteration(500)
        .check(getClass());
    } finally {
      TimeSource.unfreeze();
    }
  }
}
