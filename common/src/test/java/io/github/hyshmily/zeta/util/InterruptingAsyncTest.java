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

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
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

/**
 * Boundary tests for {@link InterruptingAsync}: a non-positive budget never runs the task, and a
 * timeout never publishes on the shared timer thread.
 */
@ZetaUnitTest
@SuppressWarnings({ "FutureReturnValueIgnored" })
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
        0L,
        TimeUnit.SECONDS
      )
    )
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("timeout must be > 0");
    assertThat(ran).isFalse();

    assertThatThrownBy(() ->
      InterruptingAsync.supplyAsync(() -> "v", Runnable::run, -1L, TimeUnit.SECONDS)
    ).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void supplyAsync_shouldPublishATimeoutOnTheCompletionExecutorNotTheTimerThread() throws Exception {
    ExecutorService load = Executors.newSingleThreadExecutor();
    ExecutorService settle = Executors.newSingleThreadExecutor();
    AtomicReference<String> callbackThread = new AtomicReference<>();
    CountDownLatch block = new CountDownLatch(1);
    CountDownLatch running = new CountDownLatch(1);
    CountDownLatch settled = new CountDownLatch(1);
    try {
      CompletableFuture<String> future = InterruptingAsync.supplyAsync(
        () -> {
          running.countDown();
          try {
            block.await();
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
      // Register before awaiting task start so the callback cannot execute inline on a completed future.
      future.whenComplete((value, failure) -> {
        callbackThread.set(Thread.currentThread().getName());
        settled.countDown();
      });
      assertThat(running.await(5, TimeUnit.SECONDS)).isTrue();

      assertThatThrownBy(future::get).isInstanceOf(ExecutionException.class).hasCauseInstanceOf(TimeoutException.class);
      assertThat(settled.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(callbackThread.get()).isNotNull();
      assertThat(callbackThread.get().toLowerCase(Locale.ROOT)).doesNotContain("delayscheduler");
    } finally {
      block.countDown();
      shutdownAndAwait(load);
      shutdownAndAwait(settle);
    }
  }

  @Test
  void completeExceptionally_shouldOffloadTimeoutAtMostOnce() throws Exception {
    ExecutorService load = Executors.newSingleThreadExecutor();
    AtomicInteger submissions = new AtomicInteger();
    AtomicBoolean offloaded = new AtomicBoolean();
    CountDownLatch block = new CountDownLatch(1);
    CountDownLatch started = new CountDownLatch(1);
    try {
      CompletableFuture<String> future = InterruptingAsync.supplyAsync(
        () -> {
          started.countDown();
          try {
            block.await();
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
      assertThat(submissions).hasValue(1);
    } finally {
      block.countDown();
      shutdownAndAwait(load);
    }
  }

  @Test
  void completeExceptionally_shouldKeepAbortedTerminalAfterWorkerExitsBeforeOffloadRuns() throws Exception {
    CountDownLatch block = new CountDownLatch(1);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch taskDone = new CountDownLatch(1);
    AtomicInteger submissions = new AtomicInteger();
    ExecutorService load = Executors.newSingleThreadExecutor();
    try {
      CompletableFuture<String> future = InterruptingAsync.supplyAsync(
        () -> {
          started.countDown();
          try {
            block.await();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return "late";
        },
        task ->
          load.execute(() -> {
            try {
              task.run();
            } finally {
              taskDone.countDown();
            }
          }),
        10L,
        TimeUnit.SECONDS,
        task -> submissions.incrementAndGet()
      );
      assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

      assertThat(future.completeExceptionally(new TimeoutException("first"))).isTrue();
      // Let run() finish its finally block while the offloaded completion has not run yet.
      block.countDown();
      assertThat(taskDone.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(future.isDone()).isFalse();

      assertThat(future.completeExceptionally(new TimeoutException("second"))).isFalse();
      assertThat(submissions).hasValue(1);
    } finally {
      block.countDown();
      shutdownAndAwait(load);
    }
  }

  private static void shutdownAndAwait(ExecutorService pool) {
    pool.shutdownNow();
    try {
      pool.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
