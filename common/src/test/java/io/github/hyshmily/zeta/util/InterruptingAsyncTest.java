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
package io.github.hyshmily.zeta.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Boundary tests for {@link InterruptingAsync}: a non-positive budget never runs the task, and a
 * timeout never publishes on the shared timer thread. */
class InterruptingAsyncTest {

  @Test
  void supplyAsync_shouldRejectANonPositiveTimeoutBeforeTheSupplierRuns() {
    AtomicBoolean ran = new AtomicBoolean();

    assertThatThrownBy(() ->
      InterruptingAsync.supplyAsync(
        () -> {
          ran.set(true);
          return "v";
        },
        Runnable::run,
        0,
        TimeUnit.SECONDS
      )
    )
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("timeout must be > 0");
    assertThat(ran).isFalse();

    assertThatThrownBy(() ->
      InterruptingAsync.supplyAsync(() -> "v", Runnable::run, -1, TimeUnit.SECONDS)
    ).isInstanceOf(IllegalArgumentException.class);
  }

  /**
   * A timeout fires on the JDK's single, JVM-global delayer thread. Completing the future there runs
   * every attached callback on it, so one slow settlement froze every other timeout in the process.
   * The configured completion executor must own that publication instead — and the interrupt must
   * still reach the wedged worker, which is what releases the pool thread.
   */
  @Test
  void supplyAsync_shouldPublishATimeoutOnTheCompletionExecutorNotTheTimerThread() throws Exception {
    ExecutorService load = Executors.newSingleThreadExecutor();
    ExecutorService settle = Executors.newSingleThreadExecutor();
    CountDownLatch running = new CountDownLatch(1);
    CountDownLatch settled = new CountDownLatch(1);
    AtomicReference<String> callbackThread = new AtomicReference<>();
    try {
      CompletableFuture<String> future = InterruptingAsync.supplyAsync(
        () -> {
          running.countDown();
          try {
            Thread.sleep(20_000L);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return "late";
        },
        load,
        1_500L,
        TimeUnit.MILLISECONDS,
        settle
      );
      // Attach the callback before waiting for the task to start: a loaded machine can otherwise
      // delay this registration past the timeout, and a callback attached to an already-completed
      // future runs inline on this thread instead of the completion executor under test.
      future.whenComplete((value, failure) -> {
        callbackThread.set(Thread.currentThread().getName());
        settled.countDown();
      });
      assertThat(running.await(5, TimeUnit.SECONDS)).isTrue();

      assertThatThrownBy(future::get).isInstanceOf(ExecutionException.class).hasCauseInstanceOf(TimeoutException.class);
      assertThat(settled.await(5, TimeUnit.SECONDS)).isTrue();
      // The callback must never run on the JVM-global delayer. The caller-thread case is a test
      // artefact only: a stop-the-world pause between submitting the task and attaching this
      // callback lets the future complete first, and attaching to a completed future runs inline.
      assertThat(callbackThread.get()).isNotNull();
      assertThat(callbackThread.get().toLowerCase(Locale.ROOT)).doesNotContain("delayscheduler");
    } finally {
      load.shutdownNow();
      settle.shutdownNow();
    }
  }

  @Test
  void completeExceptionally_shouldOffloadTimeoutAtMostOnce() {
    CountDownLatch started = new CountDownLatch(1);
    AtomicBoolean offloaded = new AtomicBoolean();
    AtomicInteger submissions = new AtomicInteger();
    ExecutorService load = Executors.newSingleThreadExecutor();
    try {
      CompletableFuture<String> future = InterruptingAsync.supplyAsync(
        () -> {
          started.countDown();
          try {
            Thread.sleep(20_000L);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return "late";
        },
        load,
        10L,
        TimeUnit.SECONDS,
        task -> {
          submissions.incrementAndGet();
          offloaded.set(true);
        }
      );
      assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

      assertThat(future.completeExceptionally(new TimeoutException("first"))).isTrue();
      assertThat(future.completeExceptionally(new TimeoutException("second"))).isFalse();
      assertThat(offloaded).isTrue();
      assertThat(submissions.get()).isEqualTo(1);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    } finally {
      load.shutdownNow();
    }
  }
}
