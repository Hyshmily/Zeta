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
package io.github.hyshmily.zeta.sync.dispatcher;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaConcurrencyTest;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.jetbrains.lincheck.datastructures.IntGen;
import org.jetbrains.lincheck.datastructures.Operation;
import org.jetbrains.lincheck.datastructures.Param;
import org.jetbrains.lincheck.datastructures.StressOptions;
import org.jetbrains.lincheck.datastructures.Validate;
import org.junit.jupiter.api.Test;

/** Verifies single-key exclusivity and drain termination invariants on {@link KeyDispatcher}. */
@ZetaConcurrencyTest
public class KeyDispatcherLincheckTest {

  private static final String[] KEYS = { "k0", "k1" };

  private final ManualScheduledExecutor executor = new ManualScheduledExecutor();
  private final ConcurrentHashMap<String, AtomicInteger> activePerKey = new ConcurrentHashMap<>();
  private final AtomicBoolean overlapDetected = new AtomicBoolean();
  private final AtomicInteger processed = new AtomicInteger();
  private final KeyDispatcher<String> dispatcher = new KeyDispatcher<>(
    executor,
    "lincheck",
    batch -> {
      for (String key : batch) {
        AtomicInteger active = activePerKey.computeIfAbsent(key, ignored -> new AtomicInteger());
        if (active.incrementAndGet() > 1) {
          overlapDetected.set(true);
        }
        try {
          processed.incrementAndGet();
        } finally {
          active.decrementAndGet();
        }
      }
    },
    16,
    4,
    64L,
    0L
  );

  @Operation
  public void submit(@Param(gen = IntGen.class, conf = "0:1") int keyIndex) {
    String key = KEYS[keyIndex];
    dispatcher.submit(key, key, 1, false);
  }

  @Operation
  public void submitControl(@Param(gen = IntGen.class, conf = "0:1") int keyIndex) {
    String key = KEYS[keyIndex];
    dispatcher.submitControl(key, key, false);
  }

  @Operation
  public void stepExecutor() {
    executor.runNext();
  }

  @Operation
  public void closeDispatcher() {
    dispatcher.close();
  }

  @Validate
  public void validate() {
    dispatcher.close();
    executor.runAllPending();
    assertThat(overlapDetected.get()).isFalse();
    assertThat(activePerKey.values()).allMatch(count -> count.get() == 0);
    AtomicInteger remaining = new AtomicInteger();
    dispatcher.forEachActiveKey(ignored -> remaining.incrementAndGet());
    assertThat(remaining.get()).isZero();
  }

  @Test
  void concurrentSubmissionsAndCloseDrainCleanly() {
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
