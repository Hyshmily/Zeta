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
package io.github.hyshmily.zeta.worker.dispatch;

import io.github.hyshmily.zeta.testkit.junit.ZetaConcurrencyTest;
import java.util.concurrent.ArrayBlockingQueue;
import org.jetbrains.lincheck.datastructures.ModelCheckingOptions;
import org.jetbrains.lincheck.datastructures.Operation;
import org.junit.jupiter.api.Test;

/**
 * Verifies linearizability of {@link DecisionDispatcher.Pending} claim and supersede transitions on
 * a queued item.
 */
@ZetaConcurrencyTest
public class DecisionDispatcherPendingLincheckTest {

  private final DecisionDispatcher.Pending pending = queuedPending();

  private static DecisionDispatcher.Pending queuedPending() {
    ArrayBlockingQueue<DecisionDispatcher.Pending> queue = new ArrayBlockingQueue<>(1);
    DecisionDispatcher.Pending item = new DecisionDispatcher.Pending("k", 1L, 1_000L, true);
    item.enqueue(queue, 0);
    return item;
  }

  @Operation
  public boolean tryClaim() {
    return pending.tryClaim();
  }

  @Operation
  public boolean owned() {
    return pending.owned();
  }

  @Operation
  public void supersede() {
    pending.supersede();
  }

  @Operation
  public boolean superseded() {
    return pending.superseded();
  }

  @Test
  void linearizability() {
    new ModelCheckingOptions()
      .actorsBefore(1)
      .threads(2)
      .actorsPerThread(2)
      .actorsAfter(1)
      .iterations(30)
      .invocationsPerIteration(1_000)
      .check(getClass());
  }
}
