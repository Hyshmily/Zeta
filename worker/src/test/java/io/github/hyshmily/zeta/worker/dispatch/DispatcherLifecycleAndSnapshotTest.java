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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.testkit.hygiene.GlobalUncaughtExceptionListener;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.github.hyshmily.zeta.worker.testkit.RecordingDecisionSink;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Lifecycle, shutdown draining, fatal drain exit, and connect-time snapshot contracts. */
@ZetaContractTest
class DispatcherLifecycleAndSnapshotTest {

  private static final WorkerIdentity IDENTITY = new WorkerIdentity("worker-1", 7L);

  private WorkerDetectionMetrics metrics;
  private SimpleMeterRegistry meterRegistry;
  private RecordingDecisionSink decisionSink;
  private WorkerBroadcaster broadcaster;
  private DecisionDispatcher dispatcher;

  @BeforeEach
  void setUp() {
    meterRegistry = new SimpleMeterRegistry();
    metrics = new WorkerDetectionMetrics(meterRegistry);
    decisionSink = new RecordingDecisionSink();
    broadcaster = new WorkerBroadcaster(decisionSink, IDENTITY, metrics, 30_000L, 65_536L);
  }

  @AfterEach
  void tearDown() {
    if (dispatcher != null) {
      dispatcher.shutdown();
    }
    meterRegistry.close();
  }

  private DecisionDispatcher started(
    int hotRate,
    int coolRate,
    int hotBurst,
    int coolBurst,
    long maxAgeMs,
    VirtualClock clock,
    DecisionDispatcher.Rollback abort
  ) {
    DecisionDispatcher created = new DecisionDispatcher(
      1_000,
      1_000,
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
    created.start();
    return created;
  }

  private DecisionDispatcher manual(int hotRate, int coolRate, int hotBurst, int coolBurst, VirtualClock clock) {
    DecisionDispatcher created = new DecisionDispatcher(
      1_000,
      1_000,
      hotRate,
      coolRate,
      hotBurst,
      coolBurst,
      30_000L,
      broadcaster,
      metrics,
      DecisionDispatcher.Rollback.NOOP,
      DecisionDispatcher.Probe.ALWAYS,
      clock.nanoSource()
    );
    created.running = true;
    created.initDrain();
    return created;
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

  private static FrameSender.Target wildcardTarget() {
    return new FrameSender.Target() {
      @Override
      public PrefixSubscription subscription() {
        return PrefixSubscription.WILDCARD;
      }

      @Override
      public int send(WireFrame frame) {
        return 1;
      }
    };
  }

  /** A connect-time snapshot runs without spending a decision send token. */
  @Test
  void aSnapshotIsPublishedWithoutSpendingASendToken(VirtualClock clock) throws InterruptedException {
    dispatcher = started(1, 1, 1, 1, 30_000L, clock, DecisionDispatcher.Rollback.NOOP);
    CountDownLatch published = new CountDownLatch(1);
    dispatcher.setSnapshotPublisher(targets -> published.countDown());

    dispatcher.submitSnapshot(wildcardTarget());

    assertThat(published.await(2, TimeUnit.SECONDS)).isTrue();
  }

  /** A snapshot batch publisher coalesces multiple queued targets into one drain-thread call. */
  @Test
  void submitSnapshotTargetsCoalescesIntoOneBatchAndRejectsUnwiredPublisher(VirtualClock clock) {
    dispatcher = manual(1_000, 1_000, 8, 8, clock);
    FrameSender.Target first = wildcardTarget();
    FrameSender.Target second = wildcardTarget();

    assertThatThrownBy(() -> dispatcher.submitSnapshot(first)).isInstanceOf(IllegalStateException.class);

    List<List<FrameSender.Target>> batches = new CopyOnWriteArrayList<>();
    dispatcher.setSnapshotPublisher(batches::add);
    dispatcher.submitSnapshot(first);
    dispatcher.submitSnapshot(second);
    dispatcher.drainOnce();

    assertThat(batches)
      .singleElement()
      .satisfies(batch -> assertThat(batch).containsExactly(first, second));
  }

  /** A snapshot submitted after shutdown does not execute. */
  @Test
  void aSnapshotSubmittedAfterShutdownDoesNotRun(VirtualClock clock) {
    dispatcher = started(1_000, 1_000, 8, 32, 30_000L, clock, DecisionDispatcher.Rollback.NOOP);
    AtomicBoolean ran = new AtomicBoolean();
    dispatcher.setSnapshotPublisher(targets -> ran.set(true));
    dispatcher.shutdown();

    dispatcher.submitSnapshot(wildcardTarget());

    assertThat(ran).isFalse();
  }

  @Test
  void routesBothDecisionTypesToTheFunnel(VirtualClock clock) {
    dispatcher = manual(1_000, 1_000, 8, 32, clock);

    dispatcher.submit(ZetaDecision.hot("h", 1L));
    dispatcher.submit(ZetaDecision.cool("c", 2L));
    dispatcher.drainOnce();

    assertThat(untagged("hot")).isEqualTo(1.0d);
    assertThat(untagged("cool")).isEqualTo(1.0d);
  }

  @Test
  void refusesSubmissionsAfterShutdown(VirtualClock clock) {
    dispatcher = started(1_000, 1_000, 8, 32, 30_000L, clock, DecisionDispatcher.Rollback.NOOP);
    dispatcher.shutdown();

    dispatcher.submit(ZetaDecision.hot("h", 1L));

    assertThat(counter("dropped", "hot")).isEqualTo(1.0d);
  }

  /** A head moved into the look-ahead slot still counts toward lane depth. */
  @Test
  void aHeadTakenIntoTheLookAheadSlotStillCountsTowardsTheDepth(VirtualClock clock) {
    dispatcher = manual(1, 1, 1, 1, clock);
    dispatcher.submit(ZetaDecision.hot("filler", 1L));
    dispatcher.drainOnce();
    assertThat(untagged("hot")).isEqualTo(1.0d);

    dispatcher.submit(ZetaDecision.hot("starved", 2L));
    dispatcher.drainOnce();

    assertThat(dispatcher.hotDepth()).isEqualTo(1);
    assertThat(counter("dropped", "hot")).isZero();
  }

  /** Shutdown settles the item held in the look-ahead slot exactly once. */
  @Test
  void shutdownSettlesTheItemTheDrainHeldInItsLookAheadSlot(VirtualClock clock) {
    List<String> aborted = new CopyOnWriteArrayList<>();
    dispatcher = started(1, 1, 1, 1, 30_000L, clock, (key, version) -> aborted.add(key + "@" + version));
    dispatcher.submit(ZetaDecision.hot("filler", 1L));
    Await.until(() -> untagged("hot") == 1.0d);
    dispatcher.submit(ZetaDecision.hot("starved", 2L));
    Await.until(() -> dispatcher.hotLane().queue.isEmpty() && dispatcher.hotDepth() == 1);

    dispatcher.shutdown();

    assertThat(dispatcher.hotDepth()).isZero();
    assertThat(aborted).as("the look-ahead head is rolled back once").containsExactly("starved@2");
    assertThat(counter("dropped", "hot")).isEqualTo(1.0d);
  }

  /** Shutdown spends only already-available tokens and drops the remainder without waiting for refill. */
  @Test
  void shutdownDoesNotWaitForTokenRefill(VirtualClock clock) {
    dispatcher = started(1, 1, 1, 1, 30_000L, clock, DecisionDispatcher.Rollback.NOOP);
    for (int i = 0; i < 10; i++) {
      dispatcher.submit(ZetaDecision.hot("k" + i, i + 1L));
    }

    long start = System.nanoTime();
    dispatcher.shutdown();
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

    assertThat(elapsedMs).as("shutdown must not wait for the next token").isLessThan(1_000L);
    assertThat(untagged("hot") + counter("dropped", "hot"))
      .as("every queued HOT is either sent or counted as dropped")
      .isEqualTo(10.0d);
  }

  /** A blocked send during shutdown does not refill tokens from the elapsed blocked interval. */
  @Test
  void shutdownDoesNotRefillAfterTheDrainBlocksInASend(VirtualClock clock) throws Exception {
    try (RaceGate gate = new RaceGate()) {
      decisionSink.onSend(record -> gate.arriveAndWait("first-send"));
      dispatcher = started(1, 1, 1, 1, 30_000L, clock, DecisionDispatcher.Rollback.NOOP);

      dispatcher.submit(ZetaDecision.hot("first", 1L));
      gate.awaitArrivals("first-send", 1);
      dispatcher.submit(ZetaDecision.hot("queued", 2L));

      ExecutorService pool = Executors.newSingleThreadExecutor();
      try {
        Future<?> stopper = pool.submit(dispatcher::shutdown);
        Await.until(() -> !dispatcher.isRunning());
        clock.advanceMono(Duration.ofSeconds(2));
        gate.release("first-send");
        stopper.get(3, TimeUnit.SECONDS);
      } finally {
        pool.shutdownNow();
        pool.awaitTermination(3, TimeUnit.SECONDS);
      }
    }

    assertThat(untagged("hot")).as("only the token held when shutdown began may be spent").isEqualTo(1.0d);
    assertThat(counter("dropped", "hot")).as("the blocked interval must not mint a replacement token").isEqualTo(1.0d);
  }

  @Test
  void shutdownStopsRetryingAFailingBrokerAndRollsBackTheRemainder(VirtualClock clock) {
    List<String> aborted = new CopyOnWriteArrayList<>();
    decisionSink.onSend(record -> {
      throw new RuntimeException("broker down");
    });
    dispatcher = started(1_000, 1_000, 8, 32, 30_000L, clock, (key, version) -> aborted.add(key));
    for (int i = 0; i < 20; i++) {
      dispatcher.submit(ZetaDecision.hot("h" + i, i + 1L));
    }
    Await.until(() -> !aborted.isEmpty());

    long start = System.nanoTime();
    dispatcher.shutdown();
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

    assertThat(elapsedMs).as("a failing send during shutdown must not burn the join timeout").isLessThan(1_000L);
    assertThat(counter("dropped", "hot")).isEqualTo(20.0d);
    assertThat(aborted).as("every HOT that never reached the broker returned its seat").hasSize(20);
  }

  /** An escaping Error marks the dispatcher stopped so later submissions are refused immediately. */
  @Test
  void anErrorStopsTheDispatcherAndRefusesLaterSubmissions(VirtualClock clock) {
    decisionSink.onSend(record -> {
      throw new AssertionError("fatal send failure");
    });
    dispatcher = started(1_000, 1_000, 8, 32, 30_000L, clock, DecisionDispatcher.Rollback.NOOP);

    dispatcher.submit(ZetaDecision.hot("k", 1L));
    Await.until(() -> !dispatcher.isRunning());
    Await.until(
      () ->
        GlobalUncaughtExceptionListener.consumeMatching(
          "zeta-worker-broadcast-",
          error -> error instanceof AssertionError && "fatal send failure".equals(error.getMessage())
        ) >= 1,
      Duration.ofSeconds(5)
    );

    assertThat(dispatcher.isRunning()).as("the drain thread died").isFalse();
    dispatcher.submit(ZetaDecision.cool("k", 2L));
    assertThat(counter("dropped", "cool")).isEqualTo(1.0d);
  }

  /** A snapshot still queued when shutdown begins is discarded rather than published. */
  @Test
  void shutdownDoesNotPublishASnapshotQueuedBeforeIt(VirtualClock clock) throws Exception {
    AtomicBoolean published = new AtomicBoolean();
    try (RaceGate gate = new RaceGate()) {
      decisionSink.onSend(record -> gate.arriveAndWait("send"));
      dispatcher = started(1_000, 1_000, 8, 8, 30_000L, clock, DecisionDispatcher.Rollback.NOOP);
      dispatcher.setSnapshotPublisher(targets -> published.set(true));
      dispatcher.submit(ZetaDecision.hot("blocker", 1L));
      gate.awaitArrivals("send", 1);

      dispatcher.submitSnapshot(wildcardTarget());
      ExecutorService pool = Executors.newSingleThreadExecutor();
      try {
        Future<?> stopper = pool.submit(dispatcher::shutdown);
        Await.until(() -> !dispatcher.isRunning());
        gate.release("send");
        stopper.get(3, TimeUnit.SECONDS);
      } finally {
        pool.shutdownNow();
        pool.awaitTermination(3, TimeUnit.SECONDS);
      }
    }

    assertThat(published).isFalse();
  }

  /** A shutdown that beats start leaves the dispatcher permanently stopped. */
  @Test
  void aShutdownBeforeStartRefusesALaterStart(VirtualClock clock) {
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      8,
      8,
      8,
      8,
      30_000L,
      broadcaster,
      metrics,
      DecisionDispatcher.Rollback.NOOP,
      DecisionDispatcher.Probe.ALWAYS,
      clock.nanoSource()
    );

    dispatcher.shutdown();

    assertThatThrownBy(dispatcher::start).isInstanceOf(IllegalStateException.class);
  }
}
