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

import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerHeartbeatProducer;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.transport.RecordingMembershipSink;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/** Heartbeat payload: epoch and readiness. */
@ExtendWith(MockitoExtension.class)
class WorkerHeartbeatProducerTest {

  @Mock
  private HotKeyRegistry registry;

  @Test
  void sendsEpochAndReadiness() {
    RecordingMembershipSink sink = new RecordingMembershipSink();
    WorkerHeartbeatProducer producer = new WorkerHeartbeatProducer(
      sink,
      new WorkerIdentity("worker-1", 7L),
      registry,
      0L,
      "tenant-a"
    );

    producer.sendHeartbeat();

    WorkerHeartbeatMessage message = sink.only();
    assertThat(message.epoch()).isEqualTo(7L);
    assertThat(message.readyToServe()).isTrue();
    assertThat(message.appName()).isEqualTo("tenant-a");
    assertThat(message.workerId()).isEqualTo("worker-1");
    assertThat(WireCodec.decodeHeartbeat(WireCodec.encodeHeartbeat(message)))
      .as("the heartbeat survives its frame unchanged")
      .isEqualTo(message);
  }

  /**
   * A transport outage at startup must not consume the ready grace: the anchor moves only after a
   * heartbeat actually reaches the sink.
   */
  @Test
  void anchorsTheGraceAtTheFirstSuccessfulSend() {
    AtomicInteger attempts = new AtomicInteger();
    RecordingMembershipSink sink = new RecordingMembershipSink().onSend(message -> {
      if (attempts.incrementAndGet() == 1) {
        throw new RuntimeException("broker down");
      }
    });
    WorkerHeartbeatProducer producer = new WorkerHeartbeatProducer(
      sink,
      new WorkerIdentity("worker-1", 7L),
      registry,
      10L,
      null
    );

    try {
      producer.sendHeartbeat();
      TimeSource.setTimeOffsetForTest(0, 100L);
      producer.sendHeartbeat();

      assertThat(sink.sent()).hasSize(2);
      assertThat(sink.sent().get(1).readyToServe()).as("the failed first send did not anchor the grace").isFalse();
    } finally {
      TimeSource.setTimeOffsetForTest(0, 0);
    }
  }

  @Test
  void reportsNotReadyUntilTheGracePeriodElapsesOrAKeyIsHot() {
    RecordingMembershipSink sink = new RecordingMembershipSink();
    WorkerHeartbeatProducer producer = new WorkerHeartbeatProducer(
      sink,
      new WorkerIdentity("worker-1", 7L),
      registry,
      60_000L,
      null
    );

    producer.sendHeartbeat();

    assertThat(sink.only().readyToServe()).isFalse();
  }
}
