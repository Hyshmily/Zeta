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

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.worker.testkit.RecordingDecisionSink;
import io.github.hyshmily.zeta.worker.testkit.WorkerHarness;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.context.SmartLifecycle;

/** Five-step descending shutdown order, tail COOL delivery, post-shutdown refusal, and idempotency. */
@ZetaContractTest
class WorkerTwoPhaseShutdownTest {

  private static SmartLifecycle step(int phase, AtomicInteger stops) {
    return new SmartLifecycle() {
      private boolean running;

      @Override
      public void start() {
        running = true;
      }

      @Override
      public void stop() {
        running = false;
        stops.incrementAndGet();
      }

      @Override
      public boolean isRunning() {
        return running;
      }

      @Override
      public int getPhase() {
        return phase;
      }
    };
  }

  @Test
  void executesAllFiveShutdownStepsInDescendingSpringPhaseOrder(VirtualClock clock) {
    List<String> phaseLog = new ArrayList<>();
    AtomicInteger schedulingStops = new AtomicInteger();
    AtomicInteger endpointStops = new AtomicInteger();
    AtomicInteger serverCloses = new AtomicInteger();

    SmartLifecycle scheduling = step(SmartLifecycle.DEFAULT_PHASE, schedulingStops);
    SmartLifecycle endpoint = step(Integer.MAX_VALUE - 5, endpointStops);

    try (
      WorkerHarness harness = WorkerHarness.builder()
        .virtualClock(clock)
        .workerScheduling(scheduling)
        .grpcServerLifecycle(endpoint)
        .grpcWorkerServerClose(serverCloses::incrementAndGet)
        .autoStart(true)
        .build()
    ) {
      assertThat(endpoint.getPhase()).isGreaterThan(harness.scheduler().getPhase());
      assertThat(harness.scheduler().getPhase()).isGreaterThan(harness.dispatcher().getPhase());
      assertThat(scheduling.isRunning()).isTrue();
      assertThat(endpoint.isRunning()).isTrue();

      harness.shutdownInSpringPhaseOrder(phaseLog);
    }

    assertThat(phaseLog).containsExactly(
      WorkerHarness.PHASE_WORKER_SCHEDULING,
      WorkerHarness.PHASE_GRPC_SERVER_LIFECYCLE,
      WorkerHarness.PHASE_COOLING_SCHEDULER,
      WorkerHarness.PHASE_DECISION_DISPATCHER,
      WorkerHarness.PHASE_GRPC_WORKER_SERVER
    );
    assertThat(schedulingStops).hasValue(1);
    assertThat(endpointStops).hasValue(1);
    assertThat(serverCloses).hasValue(1);
  }

  @Test
  void deliversQueuedTailCoolBeforeClosingServerAndRefusesPostShutdownWork(VirtualClock clock) {
    AtomicInteger serverCloses = new AtomicInteger();
    List<String> observedServerState = new ArrayList<>();
    RecordingDecisionSink sink = new RecordingDecisionSink().onSend(sent ->
      observedServerState.add(sent.kind() + ":" + serverCloses.get())
    );

    try (
      WorkerHarness harness = WorkerHarness.builder()
        .virtualClock(clock)
        .decisionSink(sink)
        .grpcWorkerServerClose(serverCloses::incrementAndGet)
        .autoStart(true)
        .build()
    ) {
      harness.dispatcher().submit(ZetaDecision.cool("tail-key", 1L));
      harness.shutdownInSpringPhaseOrder();

      assertThat(observedServerState).containsExactly("COOL:0");
      harness.assertSent(DecisionKind.COOL, 1L);
      assertThat(serverCloses).hasValue(1);

      harness.dispatcher().submit(ZetaDecision.hot("after-close", 2L));
      harness.assertFailed(DecisionKind.HOT, 1L);
      assertThat(sink.sent()).hasSize(1);
    }
  }

  @Test
  void shutdownAndCloseAreIdempotent(VirtualClock clock) {
    List<String> phaseLog = new ArrayList<>();
    AtomicInteger schedulingStops = new AtomicInteger();
    AtomicInteger endpointStops = new AtomicInteger();
    AtomicInteger serverCloses = new AtomicInteger();

    WorkerHarness harness = WorkerHarness.builder()
      .virtualClock(clock)
      .workerScheduling(step(SmartLifecycle.DEFAULT_PHASE, schedulingStops))
      .grpcServerLifecycle(step(Integer.MAX_VALUE - 5, endpointStops))
      .grpcWorkerServerClose(serverCloses::incrementAndGet)
      .autoStart(true)
      .build();

    harness.shutdownInSpringPhaseOrder(phaseLog);
    harness.shutdownInSpringPhaseOrder(phaseLog);
    harness.close();

    assertThat(phaseLog).hasSize(5);
    assertThat(schedulingStops).hasValue(1);
    assertThat(endpointStops).hasValue(1);
    assertThat(serverCloses).hasValue(1);
  }
}
