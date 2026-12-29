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

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.context.ApplicationEventPublisher;

/** Readiness publication ordering, drain delay handling, and lifecycle phase for {@link WorkerGracefulShutdown}. */
@ZetaUnitTest
class WorkerGracefulShutdownTest {

  @Test
  void publishesRefusingTrafficBeforePausingForDrainDelay() {
    List<String> events = new ArrayList<>();
    ApplicationEventPublisher publisher = event -> {
      if (event instanceof AvailabilityChangeEvent<?> change) {
        events.add("state:" + change.getState());
      }
    };

    WorkerGracefulShutdown shutdown = new WorkerGracefulShutdown(
      publisher,
      2_500L,
      () -> {},
      () -> {},
      ms -> events.add("pause:" + ms)
    );
    shutdown.start();
    assertThat(shutdown.isRunning()).isTrue();

    shutdown.stop();
    shutdown.stop();

    assertThat(shutdown.isRunning()).isFalse();
    assertThat(events).containsExactly("state:" + ReadinessState.REFUSING_TRAFFIC, "pause:2500");
  }

  @Test
  void skipsPauseWhenDrainDelayIsZero() {
    List<String> events = new ArrayList<>();
    ApplicationEventPublisher publisher = event -> {
      if (event instanceof AvailabilityChangeEvent<?> change) {
        events.add("state:" + change.getState());
      }
    };

    WorkerGracefulShutdown shutdown = new WorkerGracefulShutdown(
      publisher,
      0L,
      () -> {},
      () -> {},
      ms -> events.add("pause:" + ms)
    );
    shutdown.start();
    shutdown.stop();

    assertThat(events).containsExactly("state:" + ReadinessState.REFUSING_TRAFFIC);
  }

  @Test
  void stopsBeforeWorkerSchedulingAndGrpcLifecycle() {
    WorkerGracefulShutdown shutdown = new WorkerGracefulShutdown(event -> {}, 0L, () -> {}, () -> {}, ms -> {});
    WorkerAutoConfiguration.WorkerScheduling scheduling = new WorkerAutoConfiguration.WorkerScheduling(List.of());

    assertThat(shutdown.getPhase()).isEqualTo(Integer.MAX_VALUE);
    assertThat(shutdown.getPhase()).isGreaterThan(scheduling.getPhase());
    assertThat(scheduling.getPhase()).isGreaterThan(Integer.MAX_VALUE - 5);
  }
}
