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
package io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoaderOutcome;
import io.github.hyshmily.zeta.testkit.junit.ZetaConcurrencyTest;
import java.util.concurrent.atomic.AtomicInteger;
import org.jetbrains.lincheck.datastructures.IntGen;
import org.jetbrains.lincheck.datastructures.Operation;
import org.jetbrains.lincheck.datastructures.Param;
import org.jetbrains.lincheck.datastructures.StressOptions;
import org.jetbrains.lincheck.datastructures.Validate;
import org.junit.jupiter.api.Test;

/** Verifies {@link SingleFlight} election retirement, invalidation safety, and load settlement invariants. */
@ZetaConcurrencyTest
public class SingleFlightLincheckTest {

  private static final String[] KEYS = { "k0", "k1" };

  private final AtomicInteger commits = new AtomicInteger();
  private final SingleFlight flight = new SingleFlight(
    16,
    5_000L,
    2_000L,
    Runnable::run,
    Runnable::run,
    new CircuitBreakerRegistry(new ZetaCircuitBreakerProperties(), 16, null)
  );

  @Operation
  public void loadCallerRuns(@Param(gen = IntGen.class, conf = "0:1") int keyIndex) {
    String key = KEYS[keyIndex];
    LoaderOutcome<String> outcome = flight.load(key, () -> "v-" + key, true, value -> commits.incrementAndGet());
    assertThat(outcome).isNotNull();
  }

  @Operation
  public void invalidate(@Param(gen = IntGen.class, conf = "0:1") int keyIndex) {
    flight.invalidate(KEYS[keyIndex]);
  }

  @Operation
  public void invalidatePrefix() {
    flight.invalidatePrefix("k");
  }

  @Operation
  public void invalidateAll() {
    flight.invalidateAll();
  }

  @Validate
  public void validate() {
    assertThat(flight.estimatedInFlightSize()).isZero();
    assertThat(commits.get()).isNotNegative();
  }

  @Test
  void concurrentLoadsAndInvalidationsLeaveNoOrphanFlights() {
    new StressOptions()
      .actorsBefore(1)
      .threads(3)
      .actorsPerThread(3)
      .actorsAfter(1)
      .iterations(30)
      .invocationsPerIteration(300)
      .check(getClass());
  }
}
