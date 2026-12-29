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

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.github.hyshmily.zeta.worker.testkit.RecordingDecisionSink;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Delivery classification, debounce window, retention tiers, and capacity eviction for {@link WorkerBroadcaster}. */
@ZetaContractTest
class WorkerBroadcasterTest {

  private static final WorkerIdentity IDENTITY = new WorkerIdentity("worker-1", 7L);

  private RecordingDecisionSink sink;
  private WorkerBroadcaster broadcaster;

  @BeforeEach
  void setUp() {
    sink = new RecordingDecisionSink();
    broadcaster = new WorkerBroadcaster(sink, IDENTITY, new WorkerDetectionMetrics(null), 30_000L, 65_536L);
  }

  @Test
  void shouldSendHotWithTheDecidedKeyAndKind() {
    broadcaster.send("myKey", DecisionKind.HOT, 1L, Long.MAX_VALUE);

    RecordingDecisionSink.Sent sent = sink.only();
    assertThat(sent.cacheKey()).isEqualTo("myKey");
    assertThat(sent.kind()).isEqualTo(DecisionKind.HOT);
    assertThat(sent.decisionVersion()).isPositive();
  }

  @Test
  void shouldSendCoolWithTheDecidedKeyAndKind() {
    broadcaster.send("myKey", DecisionKind.COOL, 2L, Long.MAX_VALUE);

    RecordingDecisionSink.Sent sent = sink.only();
    assertThat(sent.cacheKey()).isEqualTo("myKey");
    assertThat(sent.kind()).isEqualTo(DecisionKind.COOL);
    assertThat(sent.decisionVersion()).isPositive();
  }

  /** The funnel carries the version allocated by the transition without minting a new one. */
  @Test
  void carriesTheUpstreamDecisionVersion() {
    broadcaster.send("k0", DecisionKind.COOL, 3L, Long.MAX_VALUE);
    broadcaster.send("k1", DecisionKind.HOT, 4L, Long.MAX_VALUE);
    broadcaster.send("k2", DecisionKind.HOT, 5L, Long.MAX_VALUE);
    broadcaster.send("k3", DecisionKind.HOT, 6L, Long.MAX_VALUE);

    List<RecordingDecisionSink.Sent> sent = sink.sent();
    assertThat(sent).hasSize(4);
    for (int i = 0; i < sent.size(); i++) {
      assertThat(sent.get(i).decisionVersion())
        .as("message %d", i)
        .isEqualTo(3L + i);
    }
  }

  @Test
  void shouldHandleEmptyKey() {
    broadcaster.send("", DecisionKind.HOT, 7L, Long.MAX_VALUE);
    assertThat(sink.only().cacheKey()).isEmpty();
  }

  @Test
  void sendBroadcast_whenTheSinkThrows_shouldSwallow() {
    sink.onSend(record -> {
      throw new RuntimeException("connection lost");
    });

    assertThat(broadcaster.send("key", DecisionKind.HOT, 14L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.FAILED
    );
  }

  /** A frame accepted by zero sessions is undelivered and establishes no confirmed wire record. */
  @Test
  void aSendNoSessionAcceptedIsUndeliveredAndNotWireTruth() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    try {
      WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(registry);
      broadcaster = new WorkerBroadcaster(sink.receivers(0), IDENTITY, metrics, 30_000L, 65_536L);

      assertThat(broadcaster.send("k", DecisionKind.HOT, 7L, Long.MAX_VALUE)).isEqualTo(
        WorkerBroadcaster.Delivery.UNDELIVERED
      );
      assertThat(broadcaster.send("k", DecisionKind.HOT, 7L, Long.MAX_VALUE)).isEqualTo(
        WorkerBroadcaster.Delivery.UNDELIVERED
      );

      assertThat(
        registry
          .get(WorkerDetectionMetrics.METRIC_DECISIONS)
          .tag("kind", "hot")
          .tag("outcome", "undelivered")
          .functionCounter()
          .count()
      ).isEqualTo(2.0d);
      assertThat(
        registry
          .get(WorkerDetectionMetrics.METRIC_DECISIONS)
          .tag("kind", "hot")
          .tag("outcome", "sent")
          .functionCounter()
          .count()
      ).isZero();
    } finally {
      registry.close();
    }
  }

  @Test
  void broadcastCool_whenTheSinkThrows_shouldSwallow() {
    sink.onSend(record -> {
      throw new RuntimeException("connection lost");
    });

    assertThat(broadcaster.send("key", DecisionKind.COOL, 15L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.FAILED
    );
  }

  @Test
  void broadcastCool_shouldSendExactlyOnce() {
    assertThat(broadcaster.send("k", DecisionKind.COOL, 16L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SENT
    );
    assertThat(sink.sent()).hasSize(1);
  }

  @Test
  void broadcast_olderVersionThanAlreadySent_shouldBeDropped() {
    assertThat(broadcaster.send("k", DecisionKind.HOT, 5L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);
    assertThat(broadcaster.send("k", DecisionKind.COOL, 3L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SUPERSEDED
    );

    assertThat(sink.sent()).hasSize(1);
    RecordingDecisionSink.Sent sent = sink.only();
    assertThat(sent.decisionVersion()).isEqualTo(5L);
    assertThat(sent.kind()).isEqualTo(DecisionKind.HOT);
  }

  @Test
  void broadcast_versionAlreadyAccepted_shouldBeDroppedRegardlessOfType() {
    assertThat(broadcaster.send("k", DecisionKind.HOT, 7L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);
    assertThat(broadcaster.send("k", DecisionKind.COOL, 7L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.ELIDED
    );
    assertThat(broadcaster.send("k", DecisionKind.COOL, 8L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);

    assertThat(sink.sent()).hasSize(2);
    assertThat(sink.sent().get(0).kind()).isEqualTo(DecisionKind.HOT);
    assertThat(sink.sent().get(1).kind()).isEqualTo(DecisionKind.COOL);
  }

  @Test
  void broadcast_coolInsideTheDebounceWindowIsElided() {
    assertThat(broadcaster.send("k", DecisionKind.COOL, 20L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SENT
    );
    assertThat(broadcaster.send("k", DecisionKind.COOL, 21L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.ELIDED
    );
    assertThat(broadcaster.acceptedVersion("k")).isEqualTo(21L);
    assertThat(broadcaster.send("k", DecisionKind.HOT, 22L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);

    assertThat(sink.sent()).hasSize(2);
    assertThat(sink.sent().get(0).kind()).isEqualTo(DecisionKind.COOL);
    assertThat(sink.sent().get(1).kind()).isEqualTo(DecisionKind.HOT);
  }

  @Test
  void aDebouncedDecisionPastItsAgeBoundIsElidedNotExpired() {
    assertThat(broadcaster.send("k", DecisionKind.COOL, 40L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SENT
    );
    assertThat(broadcaster.send("k", DecisionKind.COOL, 41L, 0L)).isEqualTo(WorkerBroadcaster.Delivery.ELIDED);
  }

  @Test
  void aHotPastThe30BitMillisecondAliasBoundaryIsNotDebounced(VirtualClock clock) {
    assertThat(broadcaster.send("k", DecisionKind.HOT, 60L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);

    clock.advanceMono(Duration.ofMillis((1L << 30) + 1L));

    assertThat(broadcaster.send("k", DecisionKind.HOT, 61L, Long.MAX_VALUE))
      .as("the debounce anchor is a full 64-bit monotonic instant")
      .isEqualTo(WorkerBroadcaster.Delivery.SENT);
    assertThat(sink.sent()).hasSize(2);
  }

  @Test
  void aCoolAfterACoolOutsideTheDebounceWindowIsSent(VirtualClock clock) {
    assertThat(broadcaster.send("k", DecisionKind.COOL, 30L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SENT
    );
    clock.advanceMono(Duration.ofMillis(150));
    assertThat(broadcaster.send("k", DecisionKind.COOL, 31L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SENT
    );

    assertThat(sink.sent()).hasSize(2);
  }

  @Test
  void aFailedHotKeepsTheConfirmedWatermarkAndClearsTheDebounceAnchor(VirtualClock clock) {
    AtomicInteger sends = new AtomicInteger();
    sink.onSend(record -> {
      if (sends.incrementAndGet() == 2) {
        throw new RuntimeException("broker down");
      }
    });

    assertThat(broadcaster.send("k", DecisionKind.HOT, 1L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);
    clock.advanceMono(Duration.ofMillis(150));
    assertThat(broadcaster.send("k", DecisionKind.HOT, 2L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.FAILED
    );
    assertThat(broadcaster.acceptedVersion("k")).isEqualTo(1L);
    assertThat(broadcaster.send("k", DecisionKind.HOT, 1L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.ELIDED
    );
    assertThat(broadcaster.send("k", DecisionKind.HOT, 3L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);
    assertThat(broadcaster.send("k", DecisionKind.COOL, 4L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);

    assertThat(sink.sent()).hasSize(4);
  }

  @Test
  void aFailedCoolKeepsTheHotWatermarkAndSuppressesAStaleCool() {
    AtomicInteger sends = new AtomicInteger();
    sink.onSend(record -> {
      if (sends.incrementAndGet() == 2) {
        throw new RuntimeException("broker down");
      }
    });

    assertThat(broadcaster.send("k", DecisionKind.HOT, 10L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);
    assertThat(broadcaster.send("k", DecisionKind.COOL, 11L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.FAILED
    );
    assertThat(broadcaster.acceptedVersion("k")).isEqualTo(10L);
    assertThat(broadcaster.send("k", DecisionKind.COOL, 9L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SUPERSEDED
    );

    assertThat(sink.sent()).hasSize(2);
  }

  @Test
  void aHotAcceptedRecordOutlivesTheQueueAgeBound(VirtualClock clock) {
    broadcaster = new WorkerBroadcaster(sink, IDENTITY, new WorkerDetectionMetrics(null), 1L, 65_536L);

    assertThat(broadcaster.send("k", DecisionKind.HOT, 1L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);
    clock.advanceMono(Duration.ofMillis(20));
    assertThat(broadcaster.send("k", DecisionKind.COOL, 2L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);

    assertThat(sink.sent()).hasSize(2);
  }

  @Test
  void aCoolEntryBehindARemovedHeadStillExpiresOnTime(VirtualClock clock) {
    broadcaster = new WorkerBroadcaster(sink, IDENTITY, new WorkerDetectionMetrics(null), 500L, 65_536L);

    assertThat(broadcaster.send("oldest", DecisionKind.COOL, 1L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SENT
    );
    assertThat(broadcaster.send("second", DecisionKind.COOL, 2L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SENT
    );

    clock.advanceMono(Duration.ofMillis(250));
    assertThat(broadcaster.send("oldest", DecisionKind.COOL, 3L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SENT
    );

    clock.advanceMono(Duration.ofMillis(850));
    assertThat(broadcaster.acceptedVersion("second")).isZero();
    assertThat(broadcaster.acceptedVersion("oldest")).isEqualTo(3L);
  }

  @Test
  void anExpiredCoolGivesUpTheHotRecordsLongRetention(VirtualClock clock) {
    broadcaster = new WorkerBroadcaster(sink, IDENTITY, new WorkerDetectionMetrics(null), 20L, 65_536L);
    assertThat(broadcaster.send("k", DecisionKind.HOT, 1L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);
    assertThat(broadcaster.send("k", DecisionKind.COOL, 2L, 0L)).isEqualTo(WorkerBroadcaster.Delivery.EXPIRED);

    clock.advanceMono(Duration.ofMillis(120));

    assertThat(broadcaster.acceptedVersion("k")).isZero();
  }

  @Test
  void aHotRecordOutlivesTheCoolRetention(VirtualClock clock) {
    broadcaster = new WorkerBroadcaster(sink, IDENTITY, new WorkerDetectionMetrics(null), 20L, 65_536L);
    assertThat(broadcaster.send("k", DecisionKind.HOT, 1L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);

    clock.advanceMono(Duration.ofMillis(120));

    assertThat(broadcaster.acceptedVersion("k")).isEqualTo(1L);
  }

  @Test
  void theCapEvictsTheOldestCoolRecordBeforeAnyHotRecord() {
    broadcaster = new WorkerBroadcaster(sink, IDENTITY, new WorkerDetectionMetrics(null), 30_000L, 2L);

    assertThat(broadcaster.send("keep", DecisionKind.HOT, 1L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SENT
    );
    assertThat(broadcaster.send("a", DecisionKind.COOL, 1L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);
    assertThat(broadcaster.send("b", DecisionKind.COOL, 1L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);

    assertThat(broadcaster.acceptedVersion("keep")).isEqualTo(1L);
    assertThat(broadcaster.send("a", DecisionKind.COOL, 1L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);
    assertThat(broadcaster.send("keep", DecisionKind.HOT, 1L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.ELIDED
    );
  }

  @Test
  void aCoolFloodCannotEvictASilentHotRecord() {
    int hotKeys = 100;
    int coolKeys = 50_000;
    broadcaster = new WorkerBroadcaster(
      new RecordingDecisionSink(),
      IDENTITY,
      new WorkerDetectionMetrics(null),
      30_000L,
      1_000L
    );

    for (int i = 0; i < hotKeys; i++) {
      assertThat(broadcaster.send("hot-" + i, DecisionKind.HOT, 1L, Long.MAX_VALUE)).isEqualTo(
        WorkerBroadcaster.Delivery.SENT
      );
    }
    for (int i = 0; i < coolKeys; i++) {
      broadcaster.send("cool-" + i, DecisionKind.COOL, 1L, Long.MAX_VALUE);
    }

    for (int i = 0; i < hotKeys; i++) {
      assertThat(broadcaster.acceptedVersion("hot-" + i))
        .as("hot-%d survived the flood", i)
        .isEqualTo(1L);
    }
    assertThat(broadcaster.acceptedVersion("cool-0")).isZero();
  }

  @Test
  void acceptedVersionTracksTheFunnelWatermark() {
    assertThat(broadcaster.acceptedVersion("k")).isZero();

    broadcaster.send("k", DecisionKind.HOT, 5L, Long.MAX_VALUE);

    assertThat(broadcaster.acceptedVersion("k")).isEqualTo(5L);
    assertThat(broadcaster.acceptedVersion("other")).isZero();
  }

  @Test
  void broadcast_elidedDuplicate_shouldStillAdvanceTheVersionWatermark() {
    assertThat(broadcaster.send("flip", DecisionKind.HOT, 10L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SENT
    );
    assertThat(broadcaster.send("flip", DecisionKind.HOT, 12L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.ELIDED
    );
    assertThat(broadcaster.send("flip", DecisionKind.COOL, 11L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SUPERSEDED
    );

    assertThat(sink.sent()).hasSize(1);
    assertThat(sink.only().decisionVersion()).isEqualTo(10L);
  }

  @Test
  void aCoolWithoutAnAcceptedRecordIsSentAndEstablishesTheVersionWatermark() {
    assertThat(broadcaster.send("k", DecisionKind.COOL, 4L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);
    assertThat(broadcaster.acceptedVersion("k")).isEqualTo(4L);
    assertThat(broadcaster.send("k", DecisionKind.HOT, 1L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SUPERSEDED
    );

    assertThat(sink.sent()).hasSize(1);
  }

  @Test
  void settledElidedCoolAdvancesTheWatermark() {
    assertThat(broadcaster.send("k", DecisionKind.COOL, 4L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);
    assertThat(broadcaster.acceptedVersion("k")).isEqualTo(4L);
    assertThat(broadcaster.settleIfTerminal("k", DecisionKind.COOL, 5L, Long.MAX_VALUE, () -> true)).isEqualTo(
      WorkerBroadcaster.Delivery.ELIDED
    );
    assertThat(broadcaster.acceptedVersion("k")).isEqualTo(5L);
    assertThat(broadcaster.send("k", DecisionKind.HOT, 1L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SUPERSEDED
    );

    assertThat(sink.sent()).hasSize(1);
  }

  @Test
  void aLostClaimSettlesNothing() {
    assertThat(broadcaster.send("k", DecisionKind.COOL, 4L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);

    assertThat(broadcaster.settleIfTerminal("k", DecisionKind.COOL, 5L, Long.MAX_VALUE, () -> false)).isNull();
    assertThat(broadcaster.acceptedVersion("k")).isEqualTo(4L);
    assertThat(sink.sent()).hasSize(1);
  }

  @Test
  void anExpiredDecisionIsMeteredByTheFunnel() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    try {
      WorkerDetectionMetrics counted = new WorkerDetectionMetrics(registry);
      broadcaster = new WorkerBroadcaster(sink, IDENTITY, counted, 30_000L, 65_536L);

      assertThat(broadcaster.send("k", DecisionKind.HOT, 1L, 0L)).isEqualTo(WorkerBroadcaster.Delivery.EXPIRED);
      assertThat(broadcaster.settleIfTerminal("j", DecisionKind.COOL, 1L, 0L, () -> true)).isEqualTo(
        WorkerBroadcaster.Delivery.EXPIRED
      );

      assertThat(
        registry
          .get(WorkerDetectionMetrics.METRIC_DECISIONS)
          .tag("kind", "hot")
          .tag("outcome", "expired")
          .functionCounter()
          .count()
      ).isEqualTo(1.0d);
      assertThat(
        registry
          .get(WorkerDetectionMetrics.METRIC_DECISIONS)
          .tag("kind", "cool")
          .tag("outcome", "expired")
          .functionCounter()
          .count()
      ).isEqualTo(1.0d);
    } finally {
      registry.close();
    }
  }

  @Test
  void routesDecisionsThroughSendKeyWithCacheKey() {
    List<String> routedKeys = new java.util.ArrayList<>();
    io.github.hyshmily.zeta.transport.FrameSender keyRouter = new io.github.hyshmily.zeta.transport.FrameSender() {
      @Override
      public int send(io.github.hyshmily.zeta.transport.wire.WireFrame frame) {
        throw new AssertionError("decision must route via sendKey, not send");
      }

      @Override
      public int sendKey(String key, io.github.hyshmily.zeta.transport.wire.WireFrame frame) {
        routedKeys.add(key);
        return 1;
      }
    };
    WorkerBroadcaster routed = new WorkerBroadcaster(
      keyRouter,
      IDENTITY,
      new WorkerDetectionMetrics(null),
      30_000L,
      64L
    );

    assertThat(routed.send("orders:42", DecisionKind.HOT, 1L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.SENT
    );
    assertThat(routedKeys).containsExactly("orders:42");
  }
}
