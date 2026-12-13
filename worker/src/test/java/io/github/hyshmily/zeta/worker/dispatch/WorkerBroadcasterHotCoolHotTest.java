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

import io.github.hyshmily.zeta.model.DecisionKind;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.github.hyshmily.zeta.worker.transport.RecordingDecisionSink;
import org.junit.jupiter.api.Test;

/**
 * The 100 ms debounce is keyed by decision type: a {@code HOT -> COOL -> HOT} flip inside the
 * window is a type change, not a duplicate, so all three decisions travel. An elided flip still
 * has to keep the accepted record's retention honest.
 */
class WorkerBroadcasterHotCoolHotTest {

  /** The node id and epoch every broadcast frame is stamped with. */
  private static final WorkerIdentity IDENTITY = new WorkerIdentity("worker-1", 7L);

  /** A type change inside the debounce window is not a duplicate. */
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

    broadcaster.send("k", DecisionKind.HOT, 1L, Long.MAX_VALUE);
    broadcaster.send("k", DecisionKind.COOL, 2L, Long.MAX_VALUE);
    broadcaster.send("k", DecisionKind.HOT, 3L, Long.MAX_VALUE);

    assertThat(sink.sent()).hasSize(3);
  }

  /**
   * An expired COOL gives up the long retention; a re-promotion inside the debounce window is elided
   * (no wire message) but the Worker holds an active HOT seat again, so the settled record must take
   * the retention back. Without it the record expires after {@code 2 * maxDecisionAgeMs} while the
   * cluster still considers the key hot, and the next COOL loses its ordering watermark.
   */
  @Test
  void anElidedHotRestoresTheRetentionAnExpiredCoolGaveUp() {
    RecordingDecisionSink sink = new RecordingDecisionSink();
    WorkerBroadcaster broadcaster = new WorkerBroadcaster(
      sink,
      IDENTITY,
      "order",
      new WorkerDetectionMetrics(null),
      90L,
      65_536L
    );
    long base = TimeSource.monotonicMillis();
    TimeSource.setTimeOffsetForTest(0L, -base);
    try {
      broadcaster.send("k", DecisionKind.HOT, 1L, Long.MAX_VALUE);
      broadcaster.send("cold", DecisionKind.HOT, 1L, Long.MAX_VALUE);
      // The COOL is expired the moment it is classified: both records drop the long retention.
      broadcaster.send("k", DecisionKind.COOL, 2L, 0L);
      broadcaster.send("cold", DecisionKind.COOL, 2L, 0L);

      // Still inside the 100 ms window of the first HOT, so k's re-promotion is elided but re-arms
      // the long retention. The claim succeeds; a shutdown withdrawal would report no outcome.
      assertThat(broadcaster.settleIfTerminal("k", DecisionKind.HOT, 3L, Long.MAX_VALUE, () -> true)).isEqualTo(
        WorkerBroadcaster.Delivery.ELIDED
      );
      assertThat(broadcaster.acceptedVersion("k")).isEqualTo(3L);

      // Past 2 * maxDecisionAgeMs: the untouched COOL-state record expires, k's restored HOT one lives.
      TimeSource.setTimeOffsetForTest(0L, -base + 200L);
      assertThat(broadcaster.acceptedVersion("cold")).as("the expired COOL gave up the retention").isZero();
      assertThat(broadcaster.acceptedVersion("k")).as("an elided HOT still holds the seat").isEqualTo(3L);
      assertThat(sink.sent()).hasSize(2);
    } finally {
      TimeSource.setTimeOffsetForTest(0L, 0L);
    }
  }
}
