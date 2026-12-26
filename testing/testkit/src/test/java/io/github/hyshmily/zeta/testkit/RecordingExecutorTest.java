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
package io.github.hyshmily.zeta.testkit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.testkit.sync.RecordingExecutor;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Verifies execution modes, rejection/failure injection, gate integration, and error capture in {@link RecordingExecutor}. */
@ZetaUnitTest
class RecordingExecutorTest {

  @Test
  void executesDirectlyAndTracksCounts() {
    List<String> log = new ArrayList<>();
    try (RecordingExecutor executor = RecordingExecutor.direct()) {
      executor.execute(() -> log.add("a"));
      executor.execute(() -> log.add("b"));
      assertThat(log).containsExactly("a", "b");
      assertThat(executor.submittedCount()).isEqualTo(2);
      assertThat(executor.executedCount()).isEqualTo(2);
      assertThat(executor.rejectedCount()).isZero();
      executor.assertNoErrors();
    }
  }

  @Test
  void queuesAndStepsTasksInManualMode() {
    List<Integer> log = new ArrayList<>();
    try (RecordingExecutor executor = RecordingExecutor.manual()) {
      executor.execute(() -> log.add(1));
      executor.execute(() -> log.add(2));
      executor.execute(() -> log.add(3));
      assertThat(executor.pendingCount()).isEqualTo(3);

      assertThat(executor.runNext()).isTrue();
      assertThat(log).containsExactly(1);
      assertThat(executor.pendingCount()).isEqualTo(2);

      assertThat(executor.runAll()).isEqualTo(2);
      assertThat(executor.runNext()).isFalse();
      assertThat(log).containsExactly(1, 2, 3);
    }
  }

  @Test
  void injectsRejectionsAndFailuresAndCapturesErrors() {
    IllegalStateException boom = new IllegalStateException("boom");
    try (RecordingExecutor executor = RecordingExecutor.direct().rejectAt(1).failAt(2, boom)) {
      executor.execute(() -> {});
      assertThatThrownBy(() -> executor.execute(() -> {})).isInstanceOf(RejectedExecutionException.class);
      assertThatThrownBy(() -> executor.execute(() -> {})).isSameAs(boom);

      assertThat(executor.submittedCount()).isEqualTo(3);
      assertThat(executor.rejectedCount()).isEqualTo(1);
      assertThat(executor.executedCount()).isEqualTo(2);
      assertThat(executor.errors()).containsExactly(boom);
      assertThatThrownBy(executor::assertNoErrors).isInstanceOf(AssertionError.class).hasCause(boom);
    }
  }

  @Test
  void rejectsAllAfterRejectAllOrClose() {
    RecordingExecutor executor = RecordingExecutor.direct();
    executor.rejectAll();
    assertThatThrownBy(() -> executor.execute(() -> {})).isInstanceOf(RejectedExecutionException.class);

    RecordingExecutor closable = RecordingExecutor.manual();
    closable.close();
    assertThatThrownBy(() -> closable.execute(() -> {})).isInstanceOf(RejectedExecutionException.class);
  }

  @Test
  void pausesTaskExecutionOnConfiguredRaceGate() throws Exception {
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try (
      RaceGate gate = new RaceGate();
      RecordingExecutor executor = RecordingExecutor.direct().withGate(gate, "run")
    ) {
      Future<?> task = pool.submit(() -> executor.execute(() -> {}));
      gate.awaitArrivals("run", 1, Duration.ofSeconds(2));
      gate.assertBlocked(task, Duration.ofMillis(40));
      gate.release("run");
      task.get(2, TimeUnit.SECONDS);
      assertThat(executor.executedCount()).isEqualTo(1);
    } finally {
      pool.shutdownNow();
    }
  }
}
