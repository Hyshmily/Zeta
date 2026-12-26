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

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.github.hyshmily.zeta.worker.testkit.RecordingDecisionSink;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Supersede ordering, promotion currency probes, COOL yield limits, and rollback ledger contracts. */
@ZetaContractTest
class DispatcherSupersedingAndLedgerTest {

  private static final WorkerIdentity IDENTITY = new WorkerIdentity("worker-1", 7L);

  private WorkerDetectionMetrics metrics;
  private SimpleMeterRegistry meterRegistry;
  private RecordingDecisionSink decisionSink;
  private WorkerBroadcaster broadcaster;
  private DecisionDispatcher startedDispatcher;

  @BeforeEach
  void setUp() {
    meterRegistry = new SimpleMeterRegistry();
    metrics = new WorkerDetectionMetrics(meterRegistry);
    decisionSink = new RecordingDecisionSink();
    broadcaster = new WorkerBroadcaster(decisionSink, IDENTITY, "order", metrics, 30_000L, 65_536L);
  }

  @AfterEach
  void tearDown() {
    if (startedDispatcher != null) {
      startedDispatcher.shutdown();
    }
    meterRegistry.close();
  }

  private DecisionDispatcher manual(int hotRate, int coolRate, int hotBurst, int coolBurst, VirtualClock clock) {
    return manual(
      1_000,
      1_000,
      hotRate,
      coolRate,
      hotBurst,
      coolBurst,
      30_000L,
      broadcaster,
      DecisionDispatcher.Rollback.NOOP,
      DecisionDispatcher.Probe.ALWAYS,
      clock
    );
  }

  private DecisionDispatcher manual(
    int hotCapacity,
    int coolCapacity,
    int hotRate,
    int coolRate,
    int hotBurst,
    int coolBurst,
    long maxAgeMs,
    WorkerBroadcaster funnel,
    DecisionDispatcher.Rollback abort,
    DecisionDispatcher.Probe probe,
    VirtualClock clock
  ) {
    DecisionDispatcher dispatcher = new DecisionDispatcher(
      hotCapacity,
      coolCapacity,
      hotRate,
      coolRate,
      hotBurst,
      coolBurst,
      maxAgeMs,
      funnel,
      metrics,
      abort,
      probe,
      clock.nanoSource()
    );
    dispatcher.running = true;
    dispatcher.initDrain();
    return dispatcher;
  }

  private static HE promoted(String key, long version) {
    HE entry = mock(HE.class);
    when(entry.key()).thenReturn(key);
    when(entry.version()).thenReturn(version);
    return entry;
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

  @Test
  void submitPromotedEntryDelivers(VirtualClock clock) {
    DecisionDispatcher dispatcher = manual(1_000, 1_000, 8, 32, clock);

    dispatcher.submit(promoted("p", 1L));
    dispatcher.drainOnce();

    assertThat(untagged("hot")).isEqualTo(1.0d);
  }

  @Test
  void submitPromotedEntryReturnsTheSeatWhenTheQueueRefuses(VirtualClock clock) {
    List<String> aborted = new ArrayList<>();
    DecisionDispatcher dispatcher = manual(
      1_000,
      1_000,
      1_000,
      1_000,
      8,
      32,
      30_000L,
      broadcaster,
      (key, version) -> aborted.add(key + "@" + version),
      DecisionDispatcher.Probe.ALWAYS,
      clock
    );
    dispatcher.running = false;

    dispatcher.submit(promoted("p", 1L));

    assertThat(aborted).containsExactly("p@1");
  }

  /** A queue-full offer returns the promotion's seat synchronously. */
  @Test
  void aSaturatedPromotionOfferReturnsTheSeat(VirtualClock clock) {
    WorkerBroadcaster funnel = mock(WorkerBroadcaster.class);
    AtomicInteger broadcasts = new AtomicInteger();
    List<String> aborted = new CopyOnWriteArrayList<>();
    try (RaceGate gate = new RaceGate()) {
      when(funnel.send(anyString(), any(), anyLong(), anyLong())).thenAnswer(invocation -> {
        if (broadcasts.incrementAndGet() == 1) {
          gate.arriveAndWait("first-send");
        }
        return WorkerBroadcaster.Delivery.SENT;
      });
      startedDispatcher = new DecisionDispatcher(
        1,
        8,
        1_000_000,
        1_000_000,
        8,
        8,
        30_000L,
        funnel,
        metrics,
        (key, version) -> aborted.add(key + "@" + version),
        DecisionDispatcher.Probe.ALWAYS,
        clock.nanoSource()
      );
      startedDispatcher.start();

      startedDispatcher.submit(ZetaDecision.hot("blocker", 1L));
      gate.awaitArrivals("first-send", 1);
      startedDispatcher.submit(ZetaDecision.hot("queued", 2L));
      startedDispatcher.submit(promoted("refused", 3L));

      assertThat(aborted).containsExactly("refused@3");
    }
  }

  /** A COOL behind a failing HOT still travels on the following round. */
  @Test
  void aFailedHotDoesNotEraseTheCoolThatWasAlreadySent(VirtualClock clock) {
    List<String> sent = new ArrayList<>();
    List<String> aborted = new ArrayList<>();
    decisionSink.onSend(record -> {
      if ("flip".equals(record.cacheKey()) && record.kind() == DecisionKind.HOT) {
        throw new RuntimeException("broker down");
      }
      sent.add(record.cacheKey() + ":" + record.kind());
    });
    DecisionDispatcher dispatcher = manual(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      8,
      30_000L,
      broadcaster,
      (key, version) -> aborted.add(key + "@" + version),
      DecisionDispatcher.Probe.ALWAYS,
      clock
    );

    dispatcher.submit(ZetaDecision.cool("flip", 2L));
    dispatcher.submit(ZetaDecision.hot("flip", 3L));
    dispatcher.drainOnce();
    dispatcher.drainOnce();

    assertThat(sent).contains("flip:COOL").doesNotContain("flip:HOT");
    assertThat(aborted).containsExactly("flip@3");
  }

  @Test
  void dropsAnOvertakenHotAndStillSendsTheCool(VirtualClock clock) {
    DecisionDispatcher dispatcher = manual(1, 1_000_000, 1, 32, clock);
    dispatcher.submit(ZetaDecision.cool("filler", 1L));
    dispatcher.drainOnce();

    dispatcher.submit(ZetaDecision.hot("k", 2L));
    dispatcher.submit(ZetaDecision.cool("k", 3L));
    dispatcher.drainOnce();

    assertThat(counter("superseded", "hot")).isEqualTo(1.0d);
    assertThat(dispatcher.hotDepth()).isZero();
    assertThat(counter("elided", "cool")).isZero();
    assertThat(untagged("hot")).isZero();
    assertThat(untagged("cool")).isEqualTo(2.0d);
    assertThat(decisionSink.sent()).hasSize(2);
  }

  @Test
  void aCoolAfterADroppedHotIsStillSent(VirtualClock clock) {
    DecisionDispatcher dispatcher = manual(1, 1_000_000, 1, 32, clock);
    dispatcher.submit(ZetaDecision.cool("k", 1L));
    dispatcher.drainOnce();
    clock.advanceMono(Duration.ofMillis(150));

    dispatcher.submit(ZetaDecision.cool("filler", 2L));
    dispatcher.submit(ZetaDecision.hot("k", 3L));
    dispatcher.submit(ZetaDecision.cool("k", 4L));
    dispatcher.drainOnce();

    assertThat(counter("superseded", "hot")).isEqualTo(1.0d);
    assertThat(counter("elided", "cool")).isZero();
    assertThat(untagged("cool")).isEqualTo(3.0d);
    assertThat(untagged("hot")).isZero();
    assertThat(decisionSink.sent()).hasSize(3);
  }

  @Test
  void anAcceptedDuplicateHotDoesNotReturnItsSeat(VirtualClock clock) {
    List<String> aborted = new ArrayList<>();
    DecisionDispatcher dispatcher = manual(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000L,
      broadcaster,
      (key, version) -> aborted.add(key + "@" + version),
      DecisionDispatcher.Probe.ALWAYS,
      clock
    );

    dispatcher.submit(ZetaDecision.hot("dup", 1L));
    dispatcher.drainOnce();
    dispatcher.submit(ZetaDecision.hot("dup", 1L));
    dispatcher.drainOnce();

    assertThat(counter("elided", "hot")).isEqualTo(1.0d);
    assertThat(aborted).isEmpty();
  }

  @Test
  void aFunnelSupersededHotNeedsNoSeatRollback(VirtualClock clock) {
    WorkerBroadcaster funnel = mock(WorkerBroadcaster.class);
    when(funnel.send(anyString(), any(), anyLong(), anyLong())).thenReturn(WorkerBroadcaster.Delivery.SUPERSEDED);
    List<String> aborted = new ArrayList<>();
    DecisionDispatcher dispatcher = manual(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000L,
      funnel,
      (key, version) -> aborted.add(key + "@" + version),
      DecisionDispatcher.Probe.ALWAYS,
      clock
    );

    dispatcher.submit(ZetaDecision.hot("h", 1L));
    dispatcher.drainOnce();

    assertThat(dispatcher.hotDepth()).isZero();
    assertThat(aborted).isEmpty();
  }

  /** An unexpected drain exception leaves the single delivery thread alive for later decisions. */
  @Test
  void anUnexpectedDrainFailureDoesNotKillTheDeliveryThread(VirtualClock clock) {
    WorkerBroadcaster funnel = mock(WorkerBroadcaster.class);
    AtomicInteger broadcasts = new AtomicInteger();
    List<String> aborted = new CopyOnWriteArrayList<>();
    when(funnel.send(anyString(), any(), anyLong(), anyLong())).thenAnswer(invocation -> {
      if (broadcasts.incrementAndGet() == 1) {
        throw new IllegalStateException("boom");
      }
      return WorkerBroadcaster.Delivery.SENT;
    });
    startedDispatcher = new DecisionDispatcher(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000L,
      funnel,
      metrics,
      (key, version) -> aborted.add(key + "@" + version),
      DecisionDispatcher.Probe.ALWAYS,
      clock.nanoSource()
    );
    startedDispatcher.start();

    startedDispatcher.submit(ZetaDecision.hot("k1", 1L));
    startedDispatcher.submit(ZetaDecision.hot("k2", 2L));

    Await.until(() -> broadcasts.get() >= 2);
    assertThat(broadcasts).hasValue(2);
    assertThat(aborted).contains("k1@1");
    assertThat(counter("dropped", "hot")).isEqualTo(1.0d);
    assertThat(startedDispatcher.hotDepth()).isZero();
  }

  @Test
  void aRefusedOfferDoesNotSuppressTheDecisionAlreadyQueued(VirtualClock clock) {
    List<String> sent = new ArrayList<>();
    List<String> aborted = new ArrayList<>();
    decisionSink.onSend(record -> sent.add(record.cacheKey() + ":" + record.decisionVersion()));
    DecisionDispatcher dispatcher = manual(
      2,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000L,
      broadcaster,
      (key, version) -> aborted.add(key + "@" + version),
      DecisionDispatcher.Probe.ALWAYS,
      clock
    );

    dispatcher.submit(ZetaDecision.cool("head", 1L));
    dispatcher.drainOnce();
    dispatcher.submit(ZetaDecision.hot("head", 2L));
    dispatcher.submit(ZetaDecision.hot("head", 3L));
    dispatcher.submit(ZetaDecision.hot("head", 4L));
    dispatcher.drainOnce();

    assertThat(sent).contains("head:1", "head:3").doesNotContain("head:4");
    assertThat(aborted).contains("head@4");
  }

  @Test
  void anOlderHotBehindANewerPendingDecisionDoesNotTakeAQueueSlot(VirtualClock clock) {
    List<String> aborted = new ArrayList<>();
    DecisionDispatcher dispatcher = manual(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000L,
      broadcaster,
      (key, version) -> aborted.add(key + "@" + version),
      DecisionDispatcher.Probe.ALWAYS,
      clock
    );

    dispatcher.submit(ZetaDecision.hot("k", 5L));
    dispatcher.submit(ZetaDecision.hot("k", 4L));

    assertThat(dispatcher.hotDepth()).isEqualTo(1);
    assertThat(counter("superseded", "hot")).isEqualTo(1.0d);
    assertThat(aborted).isEmpty();
  }

  @Test
  void anOlderCoolBehindANewerCoolIsRetainedAsFallback(VirtualClock clock) {
    List<Long> sentVersions = new ArrayList<>();
    decisionSink.onSend(record -> {
      if (record.decisionVersion() == 5L) {
        throw new RuntimeException("broker down");
      }
      sentVersions.add(record.decisionVersion());
    });
    DecisionDispatcher dispatcher = manual(1_000, 1_000_000, 8, 32, clock);

    dispatcher.submit(ZetaDecision.cool("k", 5L));
    dispatcher.submit(ZetaDecision.cool("k", 4L));
    assertThat(dispatcher.coolDepth()).isEqualTo(2);

    dispatcher.drainOnce();
    dispatcher.drainOnce();

    assertThat(sentVersions).contains(4L);
  }

  @Test
  void aTokenStarvedHeadIsElidedByTheFunnelsStateMachine(VirtualClock clock) {
    DecisionDispatcher dispatcher = manual(1, 1, 1, 1, clock);
    dispatcher.submit(ZetaDecision.cool("k", 1L));
    dispatcher.drainOnce();
    assertThat(untagged("cool")).isEqualTo(1.0d);

    dispatcher.submit(ZetaDecision.cool("k", 2L));
    dispatcher.drainOnce();

    assertThat(counter("elided", "cool")).isEqualTo(1.0d);
    assertThat(counter("superseded", "cool")).isZero();
    assertThat(dispatcher.coolDepth()).isZero();
  }

  @Test
  void anElidedDecisionIsNotReportedExpired(VirtualClock clock) {
    WorkerBroadcaster funnel = mock(WorkerBroadcaster.class);
    when(funnel.send(anyString(), any(), anyLong(), anyLong())).thenReturn(WorkerBroadcaster.Delivery.ELIDED);
    DecisionDispatcher dispatcher = manual(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      8,
      1L,
      funnel,
      DecisionDispatcher.Rollback.NOOP,
      DecisionDispatcher.Probe.ALWAYS,
      clock
    );

    dispatcher.submit(ZetaDecision.cool("k", 1L));
    dispatcher.drainOnce();

    assertThat(dispatcher.coolDepth()).isZero();
    assertThat(counter("expired", "cool")).isZero();
  }

  @Test
  void aHotWhosePromotionIsNoLongerCurrentIsNotBroadcast(VirtualClock clock) {
    List<String> aborted = new ArrayList<>();
    DecisionDispatcher dispatcher = manual(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000L,
      broadcaster,
      (key, version) -> aborted.add(key + "@" + version),
      (key, version) -> false,
      clock
    );

    dispatcher.submit(ZetaDecision.hot("cooled", 7L));
    dispatcher.drainOnce();

    assertThat(counter("superseded", "hot")).isEqualTo(1.0d);
    assertThat(aborted).isEmpty();
    assertThat(untagged("hot")).isZero();
    assertThat(decisionSink.sent()).isEmpty();
  }

  @Test
  void aCoolThatFollowsADroppedHotIsStillSent(VirtualClock clock) {
    DecisionDispatcher dispatcher = manual(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000L,
      broadcaster,
      DecisionDispatcher.Rollback.NOOP,
      (key, version) -> false,
      clock
    );

    dispatcher.submit(ZetaDecision.hot("k", 1L));
    dispatcher.drainOnce();
    assertThat(counter("superseded", "hot")).isEqualTo(1.0d);

    dispatcher.submit(ZetaDecision.cool("k", 2L));
    dispatcher.drainOnce();

    assertThat(untagged("cool")).isEqualTo(1.0d);
    assertThat(untagged("hot")).isZero();
    assertThat(decisionSink.sent()).hasSize(1);
  }

  @Test
  void aQueuedHotIsDroppedWhenItsPromotionWasReleasedBeforeTheSend(VirtualClock clock) {
    List<String> aborted = new ArrayList<>();
    AtomicBoolean current = new AtomicBoolean(true);
    DecisionDispatcher dispatcher = manual(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000L,
      broadcaster,
      (key, version) -> aborted.add(key + "@" + version),
      (key, version) -> current.get(),
      clock
    );

    dispatcher.submit(ZetaDecision.hot("k", 2L));
    current.set(false);
    dispatcher.drainOnce();

    assertThat(counter("superseded", "hot")).isEqualTo(1.0d);
    assertThat(aborted).isEmpty();
    assertThat(untagged("hot")).isZero();
  }

  @Test
  void aCoolThatArrivedBeforeItsSupersededHotIsSent(VirtualClock clock) {
    DecisionDispatcher dispatcher = manual(1_000, 1_000, 8, 32, clock);

    dispatcher.submit(ZetaDecision.cool("k", 6L));
    dispatcher.submit(ZetaDecision.hot("k", 5L));
    dispatcher.drainOnce();

    assertThat(untagged("cool")).isEqualTo(1.0d);
    assertThat(counter("elided", "cool")).isZero();
    assertThat(untagged("hot")).isZero();
    assertThat(decisionSink.only().cacheKey()).isEqualTo("k");
  }

  @Test
  void aCoolWithoutAnAcceptedRecordIsSent(VirtualClock clock) {
    DecisionDispatcher dispatcher = manual(1_000, 1_000, 8, 32, clock);

    dispatcher.submit(ZetaDecision.cool("k", 2L));
    dispatcher.drainOnce();

    assertThat(untagged("cool")).isEqualTo(1.0d);
    assertThat(counter("elided", "cool")).isZero();
    assertThat(decisionSink.sent()).hasSize(1);
  }

  @Test
  void aCoolBehindAFailedHotIsStillAttempted(VirtualClock clock) {
    AtomicInteger sendAttempts = new AtomicInteger();
    decisionSink.onSend(record -> {
      sendAttempts.incrementAndGet();
      throw new RuntimeException("broker down");
    });
    DecisionDispatcher dispatcher = manual(1_000, 1_000, 8, 32, clock);

    dispatcher.submit(ZetaDecision.hot("k", 11L));
    dispatcher.submit(ZetaDecision.cool("k", 10L));
    dispatcher.drainOnce();
    dispatcher.drainOnce();

    assertThat(sendAttempts).hasValue(2);
    assertThat(counter("elided", "cool")).isZero();
  }

  @Test
  void aSupersededCoolYieldsTheRoundToItsPendingHot(VirtualClock clock) {
    List<String> sent = new ArrayList<>();
    decisionSink.onSend(record -> sent.add(record.cacheKey() + ":" + record.kind()));
    DecisionDispatcher dispatcher = manual(1_000_000, 1_000_000, 8, 32, clock);

    dispatcher.submit(ZetaDecision.hot("k", 11L));
    dispatcher.submit(ZetaDecision.cool("k", 10L));
    dispatcher.drainOnce();
    dispatcher.drainOnce();

    assertThat(sent).containsExactly("k:HOT");
    assertThat(counter("superseded", "cool")).isEqualTo(1.0d);
    assertThat(untagged("cool")).isZero();
  }

  @Test
  void anEqualVersionDuplicateStillYieldsTheCoolHeadToTheNewerHot(VirtualClock clock) {
    List<String> sent = new ArrayList<>();
    decisionSink.onSend(record -> sent.add(record.cacheKey() + ":" + record.kind()));
    DecisionDispatcher dispatcher = manual(1_000_000, 1_000_000, 8, 32, clock);

    dispatcher.submit(ZetaDecision.cool("k", 2L));
    dispatcher.submit(ZetaDecision.cool("k", 2L));
    dispatcher.submit(ZetaDecision.hot("k", 3L));
    dispatcher.drainOnce();
    dispatcher.drainOnce();

    assertThat(counter("elided", "cool")).isEqualTo(1.0d);
    assertThat(counter("superseded", "cool")).isEqualTo(1.0d);
    assertThat(sent).containsExactly("k:HOT");
    assertThat(untagged("cool")).isZero();
  }

  @Test
  void aSupersededCoolYieldsOnlyOneRoundToADeepHot(VirtualClock clock) {
    List<String> sent = new ArrayList<>();
    decisionSink.onSend(record -> sent.add(record.cacheKey() + ":" + record.kind()));
    DecisionDispatcher dispatcher = manual(1_000_000, 1_000_000, 1, 2, clock);

    dispatcher.submit(ZetaDecision.cool("k", 2L));
    dispatcher.submit(ZetaDecision.cool("u", 3L));
    dispatcher.submit(ZetaDecision.hot("h1", 4L));
    dispatcher.submit(ZetaDecision.hot("h2", 5L));
    dispatcher.submit(ZetaDecision.hot("k", 6L));
    for (int round = 0; round < 10 && (!sent.contains("k:HOT") || !sent.contains("u:COOL")); round++) {
      clock.advanceMono(Duration.ofMillis(1));
      dispatcher.drainOnce();
    }

    assertThat(sent).contains("k:HOT", "u:COOL");
    assertThat(sent.indexOf("u:COOL"))
      .as("an unrelated demotion must not wait for every HOT ahead of its key")
      .isLessThan(sent.indexOf("k:HOT"));
  }

  @Test
  void aFailedHotStillLetsItsCoolTravel(VirtualClock clock) {
    List<String> sent = new ArrayList<>();
    decisionSink.onSend(record -> {
      if (record.kind() == DecisionKind.HOT) {
        throw new RuntimeException("broker down");
      }
      sent.add(record.cacheKey() + ":" + record.kind());
    });
    DecisionDispatcher dispatcher = manual(
      1_000,
      1_000,
      1_000_000,
      1_000_000,
      8,
      32,
      30_000L,
      broadcaster,
      DecisionDispatcher.Rollback.NOOP,
      (key, version) -> version != 1L,
      clock
    );

    dispatcher.submit(ZetaDecision.hot("k", 1L));
    dispatcher.drainOnce();
    assertThat(counter("superseded", "hot")).isEqualTo(1.0d);

    dispatcher.submit(ZetaDecision.hot("k", 3L));
    dispatcher.drainOnce();
    assertThat(counter("dropped", "hot")).isEqualTo(1.0d);

    dispatcher.submit(ZetaDecision.cool("k", 4L));
    dispatcher.drainOnce();

    assertThat(sent).contains("k:COOL");
    assertThat(counter("elided", "cool")).isZero();
  }

  @Test
  void anOlderHotDoesNotSuppressANewerCool(VirtualClock clock) {
    DecisionDispatcher dispatcher = manual(1_000_000, 1_000_000, 8, 32, clock);

    dispatcher.submit(ZetaDecision.cool("k", 13L));
    dispatcher.submit(ZetaDecision.hot("k", 10L));
    dispatcher.drainOnce();

    assertThat(decisionSink.only().cacheKey()).isEqualTo("k");
    assertThat(counter("elided", "cool")).isZero();
  }

  @Test
  void aHotThatGoesStaleWhileTokenStarvedLeavesWithoutAToken(VirtualClock clock) {
    AtomicInteger probes = new AtomicInteger();
    List<String> aborted = new ArrayList<>();
    DecisionDispatcher dispatcher = manual(
      1_000,
      1_000,
      1,
      1_000_000,
      8,
      32,
      30_000L,
      broadcaster,
      (key, version) -> aborted.add(key + "@" + version),
      (key, version) -> probes.getAndIncrement() == 0,
      clock
    );

    dispatcher.submit(ZetaDecision.hot("filler", 1L));
    dispatcher.drainOnce();
    assertThat(untagged("hot")).isEqualTo(1.0d);
    probes.set(0);

    dispatcher.submit(ZetaDecision.hot("stale", 2L));
    dispatcher.drainOnce();
    dispatcher.drainOnce();

    assertThat(counter("superseded", "hot")).isEqualTo(1.0d);
    assertThat(aborted).isEmpty();
    assertThat(dispatcher.hotDepth()).isZero();
  }
}
