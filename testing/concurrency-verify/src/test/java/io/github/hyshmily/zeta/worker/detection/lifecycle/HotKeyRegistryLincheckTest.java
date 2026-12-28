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
package io.github.hyshmily.zeta.worker.detection.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaConcurrencyTest;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import org.jetbrains.lincheck.datastructures.IntGen;
import org.jetbrains.lincheck.datastructures.Operation;
import org.jetbrains.lincheck.datastructures.Param;
import org.jetbrains.lincheck.datastructures.StressOptions;
import org.jetbrains.lincheck.datastructures.Validate;
import org.junit.jupiter.api.Test;

/** Verifies seat conservation and single-retirement invariants on {@link HotKeyRegistry}. */
@ZetaConcurrencyTest
public class HotKeyRegistryLincheckTest {

  private static final int CAPACITY = 2;
  private static final String[] KEYS = { "Aa", "BB", "k3" };
  private static final WorkerDetectionMetrics METRICS = new WorkerDetectionMetrics(null);
  private static final HotKeyRule RULE = new HotKeyRule(
    "defaults",
    MatchType.REGEX,
    ".*",
    Integer.MIN_VALUE,
    -1,
    1L,
    1L,
    0L,
    10L,
    null
  );
  private static final RuleBinding BINDING = Objects.requireNonNull(
    new RuleResolver(RuleSet.of(List.of(), RULE), CAPACITY, METRICS).binding("defaults")
  );

  private final HotKeyRegistry registry = new HotKeyRegistry(
    CAPACITY,
    METRICS,
    new AtomicLong(),
    (key, now) -> 0L,
    new CoolingWheels(1)
  );

  @Operation
  public boolean promote(@Param(gen = IntGen.class, conf = "0:2") int keyIndex) {
    return registry.promote(KEYS[keyIndex], BINDING) != null;
  }

  @Operation
  public void abort(
    @Param(gen = IntGen.class, conf = "0:2") int keyIndex,
    @Param(gen = IntGen.class, conf = "1:4") int version
  ) {
    registry.abort(KEYS[keyIndex], version);
  }

  @Operation
  public void evaluateIfPresent(@Param(gen = IntGen.class, conf = "0:2") int keyIndex) {
    HE entry = registry.entry(KEYS[keyIndex]);
    if (entry != null) {
      registry.evaluate(entry);
    }
  }

  @Operation
  public boolean isHot(@Param(gen = IntGen.class, conf = "0:2") int keyIndex) {
    return registry.isHot(KEYS[keyIndex]);
  }

  @Operation
  public int repair() {
    return registry.repair();
  }

  @Validate
  public void validate() {
    assertThat(registry.availableSeats() + registry.size()).isEqualTo(CAPACITY);
    assertThat(registry.size()).isBetween(0, CAPACITY);
  }

  @Test
  void seatConservationUnderConcurrentTransitions() {
    TimeSource.freeze(10_000L, 10_000L);
    try {
      new StressOptions()
        .actorsBefore(1)
        .threads(3)
        .actorsPerThread(3)
        .actorsAfter(1)
        .iterations(30)
        .invocationsPerIteration(300)
        .check(getClass());
    } finally {
      TimeSource.unfreeze();
    }
  }
}
