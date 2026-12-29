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
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.testkit.junit.ZetaLocks;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerHeartbeatProducer;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.testkit.RecordingMembershipSink;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;

/**
 * Heartbeat payload: the Worker incarnation and its tenant. A heartbeat is liveness evidence on its
 * own, so nothing about readiness is computed here.
 */
@ZetaUnitTest
@ResourceLock(value = ZetaLocks.TIME_SOURCE, mode = ResourceAccessMode.READ)
class WorkerHeartbeatProducerTest {

  @Test
  void sendsTheIncarnationAndTheTenant() {
    RecordingMembershipSink sink = new RecordingMembershipSink();
    WorkerHeartbeatProducer producer = new WorkerHeartbeatProducer(
      sink,
      new WorkerIdentity("worker-1", 7L),
      "tenant-a"
    );

    producer.sendHeartbeat(WorkerState.ACTIVE);

    WorkerHeartbeatMessage message = sink.only();
    assertThat(message.epoch()).isEqualTo(7L);
    assertThat(message.appName()).isEqualTo("tenant-a");
    assertThat(message.workerId()).isEqualTo("worker-1");
    assertThat(WireCodec.decodeHeartbeat(WireCodec.encodeHeartbeat(message)))
      .as("the heartbeat survives its frame unchanged")
      .isEqualTo(message);
  }

  /**
   * The frame a session-open hook unicasts is the same frame the periodic broadcast sends. Its trace
   * id differs by design — one is stamped per send — so the comparison is on the incarnation and the
   * tenant, which is what the receiver records.
   */
  @Test
  void theUnicastFrameCarriesTheSameIncarnation() {
    RecordingMembershipSink sink = new RecordingMembershipSink();
    WorkerHeartbeatProducer producer = new WorkerHeartbeatProducer(
      sink,
      new WorkerIdentity("worker-1", 7L),
      "tenant-a"
    );

    WorkerHeartbeatMessage unicast = WireCodec.decodeHeartbeat(producer.heartbeatFrame(WorkerState.ACTIVE));
    producer.sendHeartbeat(WorkerState.ACTIVE);
    WorkerHeartbeatMessage broadcast = sink.only();

    assertThat(unicast).isNotNull();
    assertThat(unicast.workerId()).isEqualTo(broadcast.workerId());
    assertThat(unicast.epoch()).isEqualTo(broadcast.epoch());
    assertThat(unicast.appName()).isEqualTo(broadcast.appName());
  }

  /** A transport failure is fire-and-forget: it must not escape the scheduled task. */
  @Test
  void aFailedSendIsLoggedAndSwallowed() {
    AtomicInteger attempts = new AtomicInteger();
    RecordingMembershipSink sink = new RecordingMembershipSink().onSend(message -> {
      if (attempts.incrementAndGet() == 1) {
        throw new RuntimeException("transport down");
      }
    });
    WorkerHeartbeatProducer producer = new WorkerHeartbeatProducer(
      sink,
      new WorkerIdentity("worker-1", 7L),
      "tenant-a"
    );

    producer.sendHeartbeat(WorkerState.ACTIVE);
    producer.sendHeartbeat(WorkerState.ACTIVE);

    assertThat(sink.sent()).hasSize(2);
  }

  /**
   * One call is one heartbeat, whether or not an App is connected: the App's health gate reads the
   * arrival cadence, and a sender that suppressed its own beats would make a healthy Worker look
   * silent.
   */
  @Test
  void sendsOneHeartbeatPerCall() {
    RecordingMembershipSink sink = new RecordingMembershipSink().receivers(0);
    WorkerHeartbeatProducer producer = new WorkerHeartbeatProducer(
      sink,
      new WorkerIdentity("worker-1", 7L),
      "tenant-a"
    );

    producer.sendHeartbeat(WorkerState.ACTIVE);
    producer.sendHeartbeat(WorkerState.ACTIVE);

    assertThat(sink.sent()).hasSize(2);
  }
}
