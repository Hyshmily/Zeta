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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.github.hyshmily.zeta.worker.testkit.RecordingDecisionSink;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Wake-mask filtering and Dekker pair re-checks around the parked drain thread. */
@ZetaContractTest
class DispatcherWakeMaskDekkerTest {

  private static final WorkerIdentity IDENTITY = new WorkerIdentity("worker-1", 7L);
  private static final int MASK_EMPTY = 1 | (1 << 1) | (1 << 3);
  private static final int MASK_STARVED_HOT = (1 << 1) | (1 << 2) | (1 << 3);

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
    broadcaster = new WorkerBroadcaster(decisionSink, IDENTITY, "order", metrics, 30_000L, 65_536L);
  }

  @AfterEach
  void tearDown() {
    if (dispatcher != null) {
      dispatcher.shutdown();
    }
    meterRegistry.close();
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

  /** Only submissions matching a bit in {@code wakeMask} wake a parked drain. */
  @Test
  void onlyTheFactsTheParkedDrainWaitsForWakeIt(VirtualClock clock) {
    WorkerBroadcaster funnel = mock(WorkerBroadcaster.class);
    AtomicInteger probes = new AtomicInteger();
    List<String> sent = new CopyOnWriteArrayList<>();
    when(funnel.settleIfTerminal(anyString(), any(), anyLong(), anyLong(), any())).thenAnswer(invocation -> {
      probes.incrementAndGet();
      return null;
    });
    when(funnel.send(anyString(), any(), anyLong(), anyLong())).thenAnswer(invocation -> {
      sent.add(invocation.getArgument(0, String.class));
      return WorkerBroadcaster.Delivery.SENT;
    });
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      1,
      1_000_000,
      1,
      32,
      30_000L,
      funnel,
      metrics,
      DecisionDispatcher.Rollback.NOOP,
      DecisionDispatcher.Probe.ALWAYS,
      clock.nanoSource()
    );
    dispatcher.start();

    dispatcher.submit(ZetaDecision.hot("blocker", 1L));
    Await.until(() -> sent.contains("blocker") && dispatcher.wakeMask() == MASK_EMPTY);

    dispatcher.submit(ZetaDecision.hot("a", 2L));
    Await.until(() -> probes.get() == 1 && dispatcher.wakeMask() == MASK_STARVED_HOT);

    dispatcher.submit(ZetaDecision.hot("b", 3L));
    assertThat(dispatcher.wakeMask()).as("a HOT behind a starved head clears no wake bit").isEqualTo(MASK_STARVED_HOT);
    assertThat(probes).as("a HOT behind a starved head does not re-probe it").hasValue(1);
    assertThat(sent).containsExactly("blocker");

    dispatcher.submit(ZetaDecision.cool("cool", 9L));
    Await.until(() -> sent.contains("cool") && dispatcher.wakeMask() == MASK_STARVED_HOT);
    // Sending cool returns progress=true, so drainLoop runs one confirmation round before re-parking.
    assertThat(probes).as("only WAKE_HOT and WAKE_COOL woke the drain").hasValue(3);
  }

  /** Superseding a non-head item leaves the parked drain asleep. */
  @Test
  void aNonHeadSupersedeDoesNotWakeTheParkedDrain(VirtualClock clock) {
    WorkerBroadcaster funnel = mock(WorkerBroadcaster.class);
    AtomicInteger classifications = new AtomicInteger();
    List<String> sent = new CopyOnWriteArrayList<>();
    when(funnel.settleIfTerminal(anyString(), any(), anyLong(), anyLong(), any())).thenAnswer(invocation -> {
      classifications.incrementAndGet();
      return null;
    });
    when(funnel.send(anyString(), any(), anyLong(), anyLong())).thenAnswer(invocation -> {
      sent.add(invocation.getArgument(0, String.class));
      return WorkerBroadcaster.Delivery.SENT;
    });
    dispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      1,
      1_000_000,
      1,
      32,
      30_000L,
      funnel,
      metrics,
      DecisionDispatcher.Rollback.NOOP,
      DecisionDispatcher.Probe.ALWAYS,
      clock.nanoSource()
    );
    dispatcher.start();

    dispatcher.submit(ZetaDecision.hot("head", 1L));
    Await.until(() -> sent.contains("head") && dispatcher.wakeMask() == MASK_EMPTY);

    dispatcher.submit(ZetaDecision.hot("a", 2L));
    Await.until(() -> classifications.get() == 1 && dispatcher.wakeMask() == MASK_STARVED_HOT);

    dispatcher.submit(ZetaDecision.hot("u", 3L));
    dispatcher.submit(ZetaDecision.hot("u", 4L));
    assertThat(dispatcher.wakeMask()).as("non-head supersede clears no wake bit").isEqualTo(MASK_STARVED_HOT);
    assertThat(classifications).as("non-head supersede does not re-probe the starved head").hasValue(1);

    dispatcher.submit(ZetaDecision.cool("cool", 9L));
    Await.until(() -> sent.contains("cool") && dispatcher.wakeMask() == MASK_STARVED_HOT);
    // Sending cool returns progress=true, so drainLoop runs one confirmation round before re-parking.
    assertThat(classifications).as("only WAKE_HOT and WAKE_COOL woke the drain").hasValue(3);
  }

  /** A hot head whose promotion turns stale during the post-mask recheck leaves without waiting for a token. */
  @Test
  void aHotReleasedDuringTheParkRecheckLeavesWithoutWaitingForAToken(VirtualClock clock) {
    List<String> aborted = new ArrayList<>();
    AtomicBoolean stale = new AtomicBoolean();
    AtomicInteger probes = new AtomicInteger();
    try (RaceGate gate = new RaceGate()) {
      dispatcher = new DecisionDispatcher(
        1_000,
        1_000,
        1,
        1_000_000,
        1,
        32,
        30_000L,
        broadcaster,
        metrics,
        (key, version) -> aborted.add(key + "@" + version),
        (key, version) -> {
          if (probes.incrementAndGet() == 2) {
            gate.arriveAndWait("recheck");
          }
          return !stale.get();
        },
        clock.nanoSource()
      );
      dispatcher.start();

      dispatcher.submit(ZetaDecision.hot("filler", 1L));
      Await.until(() -> untagged("hot") == 1.0d);
      probes.set(0);

      dispatcher.submit(ZetaDecision.hot("stale", 2L));
      gate.awaitArrivals("recheck", 1);
      stale.set(true);
      gate.release("recheck");

      Await.until(() -> counter("superseded", "hot") == 1.0d);
    }

    assertThat(dispatcher.hotDepth()).isZero();
    assertThat(aborted).isEmpty();
  }

  /** A head offered between the readiness check and mask publication is seen by the post-mask recheck. */
  @Test
  void aHeadOfferedWhileTheMaskIsPublishedWakesTheDrain(VirtualClock clock) throws Exception {
    DecisionDispatcher.Pending pending = new DecisionDispatcher.Pending("k", 1L, Long.MAX_VALUE, true);
    ArrayBlockingQueue<DecisionDispatcher.Pending> racing = new ArrayBlockingQueue<>(1) {
      private boolean first = true;

      @Override
      public DecisionDispatcher.Pending poll() {
        if (first) {
          first = false;
          super.offer(pending);
          return null;
        }
        return super.poll();
      }
    };
    DecisionDispatcher.Lane hotLane = new DecisionDispatcher.Lane(racing, 1_000_000, 1_000_000);
    DecisionDispatcher.Lane coolLane = new DecisionDispatcher.Lane(1, 1_000_000, 1_000_000);
    dispatcher = new DecisionDispatcher(
      hotLane,
      coolLane,
      30_000L,
      mock(WorkerBroadcaster.class),
      metrics,
      DecisionDispatcher.Rollback.NOOP,
      DecisionDispatcher.Probe.ALWAYS,
      clock.nanoSource()
    );
    dispatcher.running = true;

    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      Future<Boolean> awaiting = pool.submit(dispatcher::awaitWork);
      assertThat(awaiting.get(1, TimeUnit.SECONDS)).isTrue();
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(2, TimeUnit.SECONDS);
    }
  }
}
