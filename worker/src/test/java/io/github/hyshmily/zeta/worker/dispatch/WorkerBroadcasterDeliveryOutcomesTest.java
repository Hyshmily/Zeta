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
import org.junit.jupiter.api.Test;

/**
 * Delivery outcome ledger ({@code SENT}, {@code UNDELIVERED}, {@code FAILED}, {@code EXPIRED}),
 * exact {@code DEDUP_WINDOW_MS = 100L} boundary, and retention restoration on elided re-promotion.
 */
@ZetaContractTest
class WorkerBroadcasterDeliveryOutcomesTest {

  private static final WorkerIdentity IDENTITY = new WorkerIdentity("worker-1", 7L);

  @Test
  void metersSentUndeliveredFailedAndExpiredOutcomesSeparately() {
    RecordingDecisionSink sink = new RecordingDecisionSink();
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    try {
      WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(registry);
      WorkerBroadcaster broadcaster = new WorkerBroadcaster(sink, IDENTITY, "order", metrics, 30_000L, 65_536L);

      assertThat(broadcaster.send("sent-hot", DecisionKind.HOT, 1L, Long.MAX_VALUE)).isEqualTo(
        WorkerBroadcaster.Delivery.SENT
      );
      assertThat(broadcaster.send("sent-cool", DecisionKind.COOL, 2L, Long.MAX_VALUE)).isEqualTo(
        WorkerBroadcaster.Delivery.SENT
      );

      sink.receivers(0);
      assertThat(broadcaster.send("undeliv-hot", DecisionKind.HOT, 3L, Long.MAX_VALUE)).isEqualTo(
        WorkerBroadcaster.Delivery.UNDELIVERED
      );
      assertThat(broadcaster.send("undeliv-cool", DecisionKind.COOL, 4L, Long.MAX_VALUE)).isEqualTo(
        WorkerBroadcaster.Delivery.UNDELIVERED
      );

      sink
        .receivers(1)
        .onSend(record -> {
          throw new RuntimeException("transport fault");
        });
      assertThat(broadcaster.send("fail-hot", DecisionKind.HOT, 5L, Long.MAX_VALUE)).isEqualTo(
        WorkerBroadcaster.Delivery.FAILED
      );
      assertThat(broadcaster.send("fail-cool", DecisionKind.COOL, 6L, Long.MAX_VALUE)).isEqualTo(
        WorkerBroadcaster.Delivery.FAILED
      );

      sink.onSend(null);
      assertThat(broadcaster.send("exp-hot", DecisionKind.HOT, 7L, 0L)).isEqualTo(WorkerBroadcaster.Delivery.EXPIRED);
      assertThat(broadcaster.send("exp-cool", DecisionKind.COOL, 8L, 0L)).isEqualTo(WorkerBroadcaster.Delivery.EXPIRED);

      assertThat(
        registry
          .get(WorkerDetectionMetrics.METRIC_DECISIONS)
          .tag("kind", "hot")
          .tag("outcome", "sent")
          .functionCounter()
          .count()
      ).isEqualTo(1.0d);
      assertThat(
        registry
          .get(WorkerDetectionMetrics.METRIC_DECISIONS)
          .tag("kind", "cool")
          .tag("outcome", "sent")
          .functionCounter()
          .count()
      ).isEqualTo(1.0d);
      assertThat(tagged(registry, "undelivered", "hot")).isEqualTo(1.0d);
      assertThat(tagged(registry, "undelivered", "cool")).isEqualTo(1.0d);
      assertThat(tagged(registry, "dropped", "hot")).isEqualTo(1.0d);
      assertThat(tagged(registry, "dropped", "cool")).isEqualTo(1.0d);
      assertThat(tagged(registry, "expired", "hot")).isEqualTo(1.0d);
      assertThat(tagged(registry, "expired", "cool")).isEqualTo(1.0d);
    } finally {
      registry.close();
    }
  }

  @Test
  void debounceWindowElidesAt99MsAndSendsAt100Ms(VirtualClock clock) {
    RecordingDecisionSink sink = new RecordingDecisionSink();
    WorkerBroadcaster broadcaster = new WorkerBroadcaster(
      sink,
      IDENTITY,
      "order",
      new WorkerDetectionMetrics(null),
      30_000L,
      65_536L
    );

    assertThat(broadcaster.send("k", DecisionKind.HOT, 1L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);

    clock.advanceMono(Duration.ofMillis(99));
    assertThat(broadcaster.send("k", DecisionKind.HOT, 2L, Long.MAX_VALUE)).isEqualTo(
      WorkerBroadcaster.Delivery.ELIDED
    );
    assertThat(broadcaster.acceptedVersion("k")).isEqualTo(2L);

    clock.advanceMono(Duration.ofMillis(1));
    assertThat(broadcaster.send("k", DecisionKind.HOT, 3L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);
    assertThat(sink.sent()).hasSize(2);
    assertThat(sink.sent().get(0).decisionVersion()).isEqualTo(1L);
    assertThat(sink.sent().get(1).decisionVersion()).isEqualTo(3L);
  }

  @Test
  void hotCoolHotInsideTheDebounceWindowIsSentThreeTimes() {
    RecordingDecisionSink sink = new RecordingDecisionSink();
    WorkerBroadcaster broadcaster = new WorkerBroadcaster(
      sink,
      IDENTITY,
      "order",
      new WorkerDetectionMetrics(null),
      30_000L,
      65_536L
    );

    assertThat(broadcaster.send("k", DecisionKind.HOT, 1L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);
    assertThat(broadcaster.send("k", DecisionKind.COOL, 2L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);
    assertThat(broadcaster.send("k", DecisionKind.HOT, 3L, Long.MAX_VALUE)).isEqualTo(WorkerBroadcaster.Delivery.SENT);

    assertThat(sink.sent()).hasSize(3);
  }

  @Test
  void anElidedHotRestoresTheRetentionAnExpiredCoolGaveUp(VirtualClock clock) {
    RecordingDecisionSink sink = new RecordingDecisionSink();
    WorkerBroadcaster broadcaster = new WorkerBroadcaster(
      sink,
      IDENTITY,
      "order",
      new WorkerDetectionMetrics(null),
      90L,
      65_536L
    );

    broadcaster.send("k", DecisionKind.HOT, 1L, Long.MAX_VALUE);
    broadcaster.send("cold", DecisionKind.HOT, 1L, Long.MAX_VALUE);
    broadcaster.send("k", DecisionKind.COOL, 2L, 0L);
    broadcaster.send("cold", DecisionKind.COOL, 2L, 0L);

    assertThat(broadcaster.settleIfTerminal("k", DecisionKind.HOT, 3L, Long.MAX_VALUE, () -> true)).isEqualTo(
      WorkerBroadcaster.Delivery.ELIDED
    );
    assertThat(broadcaster.acceptedVersion("k")).isEqualTo(3L);

    clock.advanceMono(Duration.ofMillis(200));
    assertThat(broadcaster.acceptedVersion("cold")).isZero();
    assertThat(broadcaster.acceptedVersion("k")).isEqualTo(3L);
    assertThat(sink.sent()).hasSize(2);
  }

  private static double tagged(SimpleMeterRegistry registry, String name, String type) {
    return registry
      .get(WorkerDetectionMetrics.METRIC_DECISIONS)
      .tag("kind", type)
      .tag("outcome", name)
      .functionCounter()
      .count();
  }
}
