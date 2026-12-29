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
package io.github.hyshmily.zeta.worker.config;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.testkit.junit.ZetaLocks;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerHeartbeatProducer;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.lifecycle.WorkerLifecycle;
import io.github.hyshmily.zeta.worker.testkit.RecordingMembershipSink;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.context.ApplicationEventPublisher;

/** Draining heartbeat propagation and shutdown ordering between readiness, draining signal, and drain pause. */
@ZetaUnitTest
@ResourceLock(value = ZetaLocks.TIME_SOURCE, mode = ResourceAccessMode.READ)
class WorkerDrainingShutdownTest {

  @Test
  void marksHeartbeatDrainingAfterRefusingTrafficAndBeforePause() {
    List<String> events = new ArrayList<>();
    RecordingMembershipSink sink = new RecordingMembershipSink();
    AtomicReference<WorkerLifecycle> lifecycleRef = new AtomicReference<>();
    WorkerHeartbeatProducer producer = new WorkerHeartbeatProducer(
      sink,
      new WorkerIdentity("worker-d", 9L),
      "orders",
      () -> lifecycleRef.get().state()
    );
    WorkerLifecycle lifecycle = new WorkerLifecycle(
      "orders",
      0L,
      new ManualScheduledExecutor(),
      Runnable::run,
      producer::sendHeartbeat,
      () -> {}
    );
    lifecycleRef.set(lifecycle);
    ApplicationEventPublisher publisher = event -> {
      if (event instanceof AvailabilityChangeEvent<?> change) {
        events.add("state:" + change.getState());
      }
    };

    producer.sendHeartbeat();
    assertThat(sink.sent().get(0).state()).isEqualTo(WorkerState.ACTIVE);

    WorkerGracefulShutdown shutdown = new WorkerGracefulShutdown(
      publisher,
      1_500L,
      () -> {
        events.add("draining");
        lifecycle.markDraining();
      },
      ms -> events.add("pause:" + ms)
    );
    shutdown.start();
    shutdown.stop();

    assertThat(events).containsExactly("state:" + ReadinessState.REFUSING_TRAFFIC, "draining", "pause:1500");
    assertThat(sink.sent()).hasSize(2);
    WorkerHeartbeatMessage drainingMsg = sink.sent().get(1);
    assertThat(drainingMsg.state()).isEqualTo(WorkerState.DRAINING);
    assertThat(drainingMsg.workerId()).isEqualTo("worker-d");
    assertThat(drainingMsg.epoch()).isEqualTo(9L);
    assertThat(drainingMsg.appName()).isEqualTo("orders");
    assertThat(WireCodec.decodeHeartbeat(producer.heartbeatFrame()).state()).isEqualTo(WorkerState.DRAINING);
  }
}
