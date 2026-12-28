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

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;
import static org.openjdk.jcstress.annotations.Expect.FORBIDDEN;

import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.II_Result;

/**
 * Verifies the Dekker barrier pair between producer supersede/head-slot observation and consumer
 * head-slot/wake-mask publication/supersede check in {@link DecisionDispatcher}.
 */
@JCStressTest
@Outcome(id = "1, 0", expect = ACCEPTABLE, desc = "Producer observed the hot head slot.")
@Outcome(id = "0, 1", expect = ACCEPTABLE, desc = "Consumer observed the supersede bit.")
@Outcome(id = "1, 1", expect = ACCEPTABLE, desc = "Both sides observed the peer write.")
@Outcome(id = "0, 0", expect = FORBIDDEN, desc = "Dekker pair missed both writes, risking a lost wake.")
@State
public class DecisionDispatcherDekkerJCStressTest {

  private static final int WAKE_SUPERSEDE = 1 << 2;

  private final DecisionDispatcher.Pending item = new DecisionDispatcher.Pending("k", 1L, 1_000L, true);
  private final DecisionDispatcher dispatcher = newDispatcher();

  private static DecisionDispatcher newDispatcher() {
    WorkerIdentity identity = new WorkerIdentity("w1", 1L);
    WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(null);
    WorkerBroadcaster broadcaster = new WorkerBroadcaster(frame -> 1, identity, "app", metrics, 30_000L, 64L);
    return new DecisionDispatcher(
      4,
      4,
      1,
      1,
      1,
      1,
      30_000L,
      broadcaster,
      metrics,
      DecisionDispatcher.Rollback.NOOP,
      DecisionDispatcher.Probe.ALWAYS,
      () -> 0L
    );
  }

  @Actor
  public void producer(II_Result r) {
    item.supersede();
    r.r1 = dispatcher.hotLane().peeked == item ? 1 : 0;
  }

  @Actor
  public void consumer(II_Result r) {
    dispatcher.hotLane().peeked = item;
    dispatcher.wakeMask = WAKE_SUPERSEDE;
    r.r2 = item.superseded() ? 1 : 0;
  }
}
