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

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.github.hyshmily.zeta.worker.testkit.RecordingDecisionSink;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Token-bucket pacing, expiry without tokens, work-budget progress, and undelivered accounting. */
@ZetaContractTest
class DispatcherRateLimitAndBackoffTest {

  private static final WorkerIdentity IDENTITY = new WorkerIdentity("worker-1", 7L);

  private WorkerDetectionMetrics metrics;
  private SimpleMeterRegistry meterRegistry;
  private RecordingDecisionSink decisionSink;
  private WorkerBroadcaster broadcaster;

  @BeforeEach
  void setUp() {
    meterRegistry = new SimpleMeterRegistry();
    metrics = new WorkerDetectionMetrics(meterRegistry);
    decisionSink = new RecordingDecisionSink();
    broadcaster = new WorkerBroadcaster(decisionSink, IDENTITY, "order", metrics, 30_000L, 65_536L);
  }

  @AfterEach
  void tearDown() {
    meterRegistry.close();
  }

  private DecisionDispatcher manual(
    int hotCapacity,
    int coolCapacity,
    int hotRate,
    int coolRate,
    int hotBurst,
    int coolBurst,
    long maxAgeMs,
    VirtualClock clock,
    DecisionDispatcher.Rollback abort
  ) {
    DecisionDispatcher dispatcher = new DecisionDispatcher(
      hotCapacity,
      coolCapacity,
      hotRate,
      coolRate,
      hotBurst,
      coolBurst,
      maxAgeMs,
      broadcaster,
      metrics,
      abort,
      DecisionDispatcher.Probe.ALWAYS,
      clock.nanoSource()
    );
    dispatcher.running = true;
    dispatcher.initDrain();
    return dispatcher;
  }

  private double counter(String name, String type) {
    return meterRegistry
      .get(WorkerDetectionMetrics.METRIC_DECISIONS)
      .tag("kind", type)
      .tag("outcome", name)
      .functionCounter()
      .count();
  }

  private double untagged(String name) {
    return meterRegistry
      .get(WorkerDetectionMetrics.METRIC_DECISIONS)
      .tag("kind", name)
      .tag("outcome", "sent")
      .functionCounter()
      .count();
  }

  /** Saturated expiry minus a negative monotonic sample stays positive instead of wrapping to zero. */
  @Test
  void aFarExpiryKeepsANonZeroWaitUnderANegativeClock() {
    DecisionDispatcher.Lane lane = new DecisionDispatcher.Lane(1, 1, 1);
    DecisionDispatcher.Pending pending = new DecisionDispatcher.Pending("k", 1L, Long.MAX_VALUE, true);
    lane.queue.add(pending);

    assertThat(lane.nanosToNextEvent(pending, Long.MIN_VALUE)).isPositive();
  }

  /** Token bucket caps sends to the cold-start budget plus accrued refill over elapsed virtual time. */
  @Test
  void capsTheSendRateAtTheTokenBucket(VirtualClock clock) {
    DecisionDispatcher dispatcher = manual(
      1_000,
      1_000,
      50,
      50,
      1,
      1,
      30_000L,
      clock,
      DecisionDispatcher.Rollback.NOOP
    );
    for (int i = 0; i < 20; i++) {
      dispatcher.submit(ZetaDecision.hot("k" + i, i + 1L));
    }

    assertThat(dispatcher.drainOnce()).isTrue();
    assertThat(untagged("hot")).isEqualTo(1.0d);

    clock.advanceMono(Duration.ofMillis(150));
    while (dispatcher.drainOnce()) {
      // Drain only tokens accrued during the 150 ms virtual window (7.5 tokens -> 7 sends).
    }

    assertThat(untagged("hot")).isEqualTo(8.0d);
    assertThat(decisionSink.sent()).hasSize(8);
  }

  /** Expired decisions leave the queue without waiting for the token bucket to refill. */
  @Test
  void dropsExpiredDecisionsWithoutWaitingForAToken(VirtualClock clock) {
    DecisionDispatcher dispatcher = manual(1_000, 1_000, 1, 1, 1, 1, 50L, clock, DecisionDispatcher.Rollback.NOOP);
    dispatcher.submit(ZetaDecision.hot("sent", 1L));
    dispatcher.drainOnce();

    for (int i = 0; i < 10; i++) {
      dispatcher.submit(ZetaDecision.hot("k" + i, i + 100L));
    }
    clock.advanceMono(Duration.ofMillis(150));
    dispatcher.drainOnce();

    assertThat(counter("expired", "hot")).isEqualTo(10.0d);
    assertThat(untagged("hot")).isEqualTo(1.0d);
  }

  /** A round clearing only terminal decisions counts as progress and continues without waiting for tokens. */
  @Test
  void aTerminalBacklogLargerThanTheLaneBudgetDoesNotWaitForAToken(VirtualClock clock) {
    DecisionDispatcher dispatcher = manual(2_000, 2_000, 1, 1, 1, 1, 60_000L, clock, DecisionDispatcher.Rollback.NOOP);
    dispatcher.submit(ZetaDecision.cool("k", 1L));
    dispatcher.drainOnce();
    assertThat(untagged("cool")).isEqualTo(1.0d);

    for (int version = 2; version <= 1_502; version++) {
      dispatcher.submit(ZetaDecision.cool("k", version));
    }

    assertThat(dispatcher.drainOnce()).isTrue();
    assertThat(dispatcher.drainOnce()).isTrue();
    assertThat(counter("elided", "cool")).isEqualTo(1_501.0d);
    assertThat(dispatcher.coolDepth()).isZero();
  }

  @Test
  void dropsDecisionsThatOutliveTheirMaximumResidency(VirtualClock clock) {
    DecisionDispatcher dispatcher = manual(1_000, 1_000, 5, 5, 1, 1, 20L, clock, DecisionDispatcher.Rollback.NOOP);
    for (int i = 0; i < 10; i++) {
      dispatcher.submit(ZetaDecision.hot("k" + i, i + 1L));
    }
    dispatcher.drainOnce();
    assertThat(untagged("hot")).isEqualTo(1.0d);

    clock.advanceMono(Duration.ofMillis(21));
    dispatcher.drainOnce();

    assertThat(counter("expired", "hot")).isEqualTo(9.0d);
  }

  @Test
  void anExpiredHotDecisionRollsBackItsPromotion(VirtualClock clock) {
    List<String> aborted = new ArrayList<>();
    DecisionDispatcher dispatcher = manual(1_000, 1_000, 1_000_000, 1_000_000, 8, 8, 100L, clock, (key, version) ->
      aborted.add(key + "@" + version)
    );

    dispatcher.submit(ZetaDecision.hot("first", 1L));
    dispatcher.drainOnce();
    dispatcher.submit(ZetaDecision.hot("late", 2L));
    clock.advanceMono(Duration.ofMillis(101));
    dispatcher.drainOnce();

    assertThat(aborted)
      .as("the sent decision keeps its seat; only the expired one is undone")
      .containsExactly("late@2");
  }

  /** An undelivered HOT rolls back its seat without halting subsequent queued decisions. */
  @Test
  void anUndeliveredHotRollsBackItsPromotion(VirtualClock clock) {
    List<String> aborted = new ArrayList<>();
    decisionSink.receivers(0);
    DecisionDispatcher dispatcher = manual(1_000, 1_000, 1_000, 1_000, 8, 32, 30_000L, clock, (key, version) ->
      aborted.add(key + "@" + version)
    );

    dispatcher.submit(ZetaDecision.hot("p", 1L));
    dispatcher.submit(ZetaDecision.hot("q", 3L));
    dispatcher.drainOnce();

    assertThat(aborted).containsExactlyInAnyOrder("p@1", "q@3");
    assertThat(counter("undelivered", "hot")).isEqualTo(2.0d);
    assertThat(untagged("hot")).isZero();
  }

  /** An undelivered attempt still spends a send token and burst slot. */
  @Test
  void anUndeliveredDecisionIsRateLimitedLikeASentOne(VirtualClock clock) {
    decisionSink.receivers(0);
    DecisionDispatcher dispatcher = manual(1_000, 1_000, 1, 1, 1, 1, 30_000L, clock, DecisionDispatcher.Rollback.NOOP);
    for (int i = 0; i < 10; i++) {
      dispatcher.submit(ZetaDecision.hot("k" + i, i + 1L));
    }

    assertThat(dispatcher.drainOnce()).isTrue();
    clock.advanceMono(Duration.ofMillis(100));
    assertThat(dispatcher.drainOnce()).isFalse();

    assertThat(counter("undelivered", "hot")).as("one cold-start token before the 1/s refill").isEqualTo(1.0d);
    assertThat(untagged("hot")).isZero();
  }
}
