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
package io.github.hyshmily.zeta.util.executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link PeriodicScheduler} covering phase-anchored rate cadence, overshoot skipping,
 * fixed-delay spacing, non-overlap, exception routing, cancellation, removal, and shutdown.
 */
@ZetaUnitTest
class PeriodicSchedulerTest {

  private static ThreadFactory daemonFactory(String prefix) {
    ThreadFactory base = Executors.defaultThreadFactory();
    AtomicInteger seq = new AtomicInteger();
    return runnable -> {
      Thread thread = base.newThread(runnable);
      thread.setDaemon(true);
      thread.setName(prefix + "-" + seq.incrementAndGet());
      return thread;
    };
  }

  private static PeriodicScheduler newExecutor() {
    return newExecutor(2, System::nanoTime);
  }

  private static PeriodicScheduler newExecutor(int corePoolSize, LongSupplier nanoSource) {
    PeriodicScheduler executor = new PeriodicScheduler(corePoolSize, daemonFactory("test-scheduler"), nanoSource);
    executor.setKeepAliveTime(1, TimeUnit.SECONDS);
    executor.allowCoreThreadTimeOut(true);
    return executor;
  }

  private static void shutdownAndAwait(ExecutorService pool) {
    pool.shutdownNow();
    try {
      pool.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Test
  void fixedRate_shouldNotOverlap_whenTaskExceedsPeriod() throws Exception {
    AtomicLong nanoClock = new AtomicLong();
    RecordingScheduler executor = new RecordingScheduler(2, nanoClock::get);
    AtomicInteger maxInFlight = new AtomicInteger();
    AtomicInteger inFlight = new AtomicInteger();
    AtomicInteger runs = new AtomicInteger();
    CountDownLatch done = new CountDownLatch(3);
    long periodMs = 20L;

    Runnable task = () -> {
      int cur = inFlight.incrementAndGet();
      maxInFlight.accumulateAndGet(cur, Math::max);
      try {
        int index = runs.getAndIncrement();
        if (index == 0) {
          nanoClock.set(TimeUnit.MILLISECONDS.toNanos(105L));
        } else if (index == 1) {
          nanoClock.set(TimeUnit.MILLISECONDS.toNanos(130L));
        }
      } finally {
        inFlight.decrementAndGet();
        done.countDown();
      }
    };

    ScheduledFuture<?> future = executor.scheduleAtFixedRate(task, 0L, periodMs, TimeUnit.MILLISECONDS);
    try {
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(maxInFlight).hasValue(1);
      assertThat(executor.recordedDelaysNanos().subList(0, 3)).containsExactly(
        0L,
        TimeUnit.MILLISECONDS.toNanos(15L),
        TimeUnit.MILLISECONDS.toNanos(10L)
      );
    } finally {
      future.cancel(true);
      shutdownAndAwait(executor);
    }
  }

  @Test
  void fixedRate_missedTick_skipsNoBurst() throws Exception {
    AtomicLong nanoClock = new AtomicLong();
    RecordingScheduler executor = new RecordingScheduler(1, nanoClock::get);
    AtomicInteger runs = new AtomicInteger();
    CountDownLatch done = new CountDownLatch(3);

    Runnable task = () -> {
      int index = runs.getAndIncrement();
      if (index == 0) {
        // Overshoot slots 20, 40, 60, 80, 100 ms; next slot on the grid is 120 ms (15 ms away).
        nanoClock.set(TimeUnit.MILLISECONDS.toNanos(105L));
      } else if (index == 1) {
        nanoClock.set(TimeUnit.MILLISECONDS.toNanos(124L));
      }
      done.countDown();
    };

    ScheduledFuture<?> future = executor.scheduleAtFixedRate(task, 0L, 20L, TimeUnit.MILLISECONDS);
    try {
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(executor.recordedDelaysNanos().subList(0, 3)).containsExactly(
        0L,
        TimeUnit.MILLISECONDS.toNanos(15L),
        TimeUnit.MILLISECONDS.toNanos(16L)
      );
    } finally {
      future.cancel(true);
      shutdownAndAwait(executor);
    }
  }

  @Test
  void fixedRate_phaseAnchored_noCumulativeDrift() throws Exception {
    AtomicLong nanoClock = new AtomicLong();
    RecordingScheduler executor = new RecordingScheduler(1, nanoClock::get);
    long periodNanos = TimeUnit.MILLISECONDS.toNanos(200L);
    long workNanos = TimeUnit.MILLISECONDS.toNanos(100L);
    List<Long> starts = new CopyOnWriteArrayList<>();
    CountDownLatch done = new CountDownLatch(5);
    AtomicInteger runs = new AtomicInteger();

    Runnable task = () -> {
      int index = runs.getAndIncrement();
      long start = index * periodNanos;
      starts.add(start);
      nanoClock.set(start + workNanos);
      done.countDown();
    };

    ScheduledFuture<?> future = executor.scheduleAtFixedRate(task, 0L, 200L, TimeUnit.MILLISECONDS);
    try {
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(starts.get(4) - starts.get(0)).isEqualTo(TimeUnit.MILLISECONDS.toNanos(800L));
      assertThat(executor.recordedDelaysNanos().subList(0, 5)).containsExactly(
        0L,
        workNanos,
        workNanos,
        workNanos,
        workNanos
      );
    } finally {
      future.cancel(true);
      shutdownAndAwait(executor);
    }
  }

  @Test
  void fixedRate_shouldContinueAfterTaskThrows() throws Exception {
    PeriodicScheduler executor = newExecutor();
    AtomicInteger executions = new AtomicInteger();
    CountDownLatch done = new CountDownLatch(3);

    Runnable task = () -> {
      int n = executions.incrementAndGet();
      done.countDown();
      if (n == 1) {
        throw new IllegalStateException("boom");
      }
    };

    ScheduledFuture<?> future = executor.scheduleAtFixedRate(task, 0L, 1L, TimeUnit.MILLISECONDS);
    try {
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(executions.get()).isGreaterThanOrEqualTo(3);
    } finally {
      future.cancel(true);
      shutdownAndAwait(executor);
    }
  }

  @Test
  void fixedDelay_shouldContinueAfterTaskThrows() throws Exception {
    PeriodicScheduler executor = newExecutor();
    AtomicInteger executions = new AtomicInteger();
    CountDownLatch done = new CountDownLatch(2);

    Runnable task = () -> {
      executions.incrementAndGet();
      done.countDown();
      throw new IllegalStateException("boom");
    };

    ScheduledFuture<?> future = executor.scheduleWithFixedDelay(task, 0L, 1L, TimeUnit.MILLISECONDS);
    try {
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(executions.get()).isGreaterThanOrEqualTo(2);
    } finally {
      future.cancel(true);
      shutdownAndAwait(executor);
    }
  }

  @Test
  void cancel_shouldStopTheChain() throws Exception {
    RecordingScheduler executor = new RecordingScheduler(1, System::nanoTime);
    AtomicInteger executions = new AtomicInteger();
    try (RaceGate gate = new RaceGate()) {
      ScheduledFuture<?> future = executor.scheduleAtFixedRate(
        () -> {
          executions.incrementAndGet();
          gate.arriveAndWait("run-1");
        },
        0L,
        1L,
        TimeUnit.MILLISECONDS
      );
      gate.awaitArrivals("run-1", 1);

      assertThat(future.cancel(false)).isTrue();
      assertThat(future.isCancelled()).isTrue();
      gate.release("run-1");

      // A barrier task on the single worker thread runs strictly after run-1's finally block.
      executor.submit(() -> {}).get(5, TimeUnit.SECONDS);

      assertThat(executions).hasValue(1);
      assertThat(executor.recordedDelaysNanos()).hasSize(1);
      assertThatThrownBy(future::get).isInstanceOf(CancellationException.class);
    } finally {
      shutdownAndAwait(executor);
    }
  }

  @Test
  void scheduleAtFixedRate_afterShutdown_shouldThrow() {
    PeriodicScheduler executor = newExecutor();
    try {
      executor.shutdown();
      assertThatThrownBy(() -> executor.scheduleAtFixedRate(() -> {}, 0L, 10L, TimeUnit.MILLISECONDS)).isInstanceOf(
        RejectedExecutionException.class
      );
      assertThatThrownBy(() -> executor.scheduleWithFixedDelay(() -> {}, 0L, 10L, TimeUnit.MILLISECONDS)).isInstanceOf(
        RejectedExecutionException.class
      );
    } finally {
      shutdownAndAwait(executor);
    }
  }

  @Test
  void shutdown_shouldStopTheChainSilently() throws Exception {
    PeriodicScheduler executor = newExecutor();
    AtomicInteger executions = new AtomicInteger();
    try (RaceGate gate = new RaceGate()) {
      ScheduledFuture<?> future = executor.scheduleAtFixedRate(
        () -> {
          executions.incrementAndGet();
          gate.arriveAndWait("run-1");
        },
        0L,
        10L,
        TimeUnit.MILLISECONDS
      );
      gate.awaitArrivals("run-1", 1);

      executor.shutdown();
      gate.release("run-1");

      assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
      assertThat(executions).hasValue(1);
      assertThat(future.isDone()).isTrue();
    } finally {
      shutdownAndAwait(executor);
    }
  }

  @Test
  void shutdown_whileWaitingForTheNextLink_endsTheChainImmediately() throws Exception {
    PeriodicScheduler executor = newExecutor();
    AtomicInteger executions = new AtomicInteger();
    CountDownLatch firstRun = new CountDownLatch(1);
    ScheduledFuture<?> future = executor.scheduleAtFixedRate(
      () -> {
        executions.incrementAndGet();
        firstRun.countDown();
      },
      0L,
      TimeUnit.HOURS.toMillis(1),
      TimeUnit.MILLISECONDS
    );
    try {
      assertThat(firstRun.await(5, TimeUnit.SECONDS)).isTrue();
      executor.shutdown();

      assertThat(future.isDone()).isTrue();
      assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
      assertThat(executor.getQueue()).isEmpty();
      assertThat(executions).hasValue(1);
    } finally {
      shutdownAndAwait(executor);
    }
  }

  @Test
  void schedule_shouldKeepJdkOneShotSemantics() throws Exception {
    PeriodicScheduler executor = newExecutor();
    CountDownLatch ran = new CountDownLatch(1);
    ScheduledFuture<?> future = executor.schedule(ran::countDown, 1L, TimeUnit.MILLISECONDS);
    try {
      assertThat(ran.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(future.get(1, TimeUnit.SECONDS)).isNull();
    } finally {
      shutdownAndAwait(executor);
    }
  }

  @Test
  void scheduleWithFixedDelay_shouldNotOverlapAndKeepConfiguredDelay() throws Exception {
    AtomicLong nanoClock = new AtomicLong();
    RecordingScheduler executor = new RecordingScheduler(2, nanoClock::get);
    AtomicInteger maxInFlight = new AtomicInteger();
    AtomicInteger inFlight = new AtomicInteger();
    CountDownLatch done = new CountDownLatch(3);

    Runnable task = () -> {
      int cur = inFlight.incrementAndGet();
      maxInFlight.accumulateAndGet(cur, Math::max);
      try {
        nanoClock.addAndGet(TimeUnit.MILLISECONDS.toNanos(50L));
      } finally {
        inFlight.decrementAndGet();
        done.countDown();
      }
    };

    ScheduledFuture<?> future = executor.scheduleWithFixedDelay(task, 0L, 10L, TimeUnit.MILLISECONDS);
    try {
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(maxInFlight).hasValue(1);
      long expectedDelay = TimeUnit.MILLISECONDS.toNanos(10L);
      assertThat(executor.recordedDelaysNanos().subList(0, 3)).containsExactly(0L, expectedDelay, expectedDelay);
    } finally {
      future.cancel(true);
      shutdownAndAwait(executor);
    }
  }

  @Test
  void remove_shouldStopTheChainByOriginalCommand() throws Exception {
    PeriodicScheduler executor = newExecutor();
    AtomicInteger executions = new AtomicInteger();
    CountDownLatch firstRun = new CountDownLatch(1);
    Runnable task = () -> {
      executions.incrementAndGet();
      firstRun.countDown();
    };
    ScheduledFuture<?> future = executor.scheduleAtFixedRate(
      task,
      0L,
      TimeUnit.HOURS.toMillis(1),
      TimeUnit.MILLISECONDS
    );
    try {
      assertThat(firstRun.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(executor.remove(task)).isTrue();
      assertThat(future.isDone()).isTrue();
      Await.until(() -> executor.getQueue().isEmpty());
      assertThat(executions).hasValue(1);
      assertThat(executor.remove(task)).isFalse();
    } finally {
      shutdownAndAwait(executor);
    }
  }

  @Test
  void getBeforeStart_shouldNotBeDone() throws Exception {
    PeriodicScheduler executor = newExecutor();
    CountDownLatch ran = new CountDownLatch(1);
    ScheduledFuture<?> future = executor.scheduleAtFixedRate(ran::countDown, 30L, 10L, TimeUnit.MILLISECONDS);
    try {
      assertThat(future.isDone()).isFalse();
      assertThat(ran.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(future.cancel(true)).isTrue();
      assertThat(future.isCancelled()).isTrue();
    } finally {
      shutdownAndAwait(executor);
    }
  }

  @Test
  void get_shouldBlockUntilTheChainTerminates() throws Exception {
    PeriodicScheduler executor = newExecutor();
    ScheduledFuture<?> future = executor.scheduleAtFixedRate(
      () -> {},
      0L,
      TimeUnit.HOURS.toMillis(1),
      TimeUnit.MILLISECONDS
    );
    try {
      assertThatThrownBy(() -> future.get(20L, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
      assertThat(future.isDone()).isFalse();

      executor.shutdown();

      assertThat(future.get(1, TimeUnit.SECONDS)).isNull();
      assertThat(future.isDone()).isTrue();
    } finally {
      shutdownAndAwait(executor);
    }
  }

  @Test
  void get_afterCancel_shouldThrowWhileTheRunIsStillExecuting() throws Exception {
    PeriodicScheduler executor = newExecutor();
    try (RaceGate gate = new RaceGate()) {
      ScheduledFuture<?> future = executor.scheduleAtFixedRate(
        () -> gate.arriveAndWait("running"),
        0L,
        TimeUnit.HOURS.toMillis(1),
        TimeUnit.MILLISECONDS
      );
      gate.awaitArrivals("running", 1);

      assertThat(future.cancel(false)).isTrue();
      assertThatThrownBy(future::get).isInstanceOf(CancellationException.class);
    } finally {
      shutdownAndAwait(executor);
    }
  }

  @Test
  void constructor_shouldBeUsable() {
    PeriodicScheduler scheduler = new PeriodicScheduler(1, daemonFactory("ctor"));
    try {
      assertThat(scheduler.getPoolSize()).isZero();
    } finally {
      shutdownAndAwait(scheduler);
    }
  }

  @Test
  void fixedRate_zeroPeriod_shouldThrow() {
    PeriodicScheduler executor = newExecutor();
    try {
      assertThatThrownBy(() -> executor.scheduleAtFixedRate(() -> {}, 0L, 0L, TimeUnit.MILLISECONDS)).isInstanceOf(
        IllegalArgumentException.class
      );
    } finally {
      shutdownAndAwait(executor);
    }
  }

  @Test
  void fixedDelay_nonPositiveDelay_shouldThrow() {
    PeriodicScheduler executor = newExecutor();
    try {
      assertThatThrownBy(() -> executor.scheduleWithFixedDelay(() -> {}, 0L, 0L, TimeUnit.MILLISECONDS)).isInstanceOf(
        IllegalArgumentException.class
      );
      assertThatThrownBy(() -> executor.scheduleWithFixedDelay(() -> {}, 0L, -1L, TimeUnit.MILLISECONDS)).isInstanceOf(
        IllegalArgumentException.class
      );
    } finally {
      shutdownAndAwait(executor);
    }
  }

  @Test
  void fixedRate_exception_reachesErrorListener() throws Exception {
    AtomicInteger executions = new AtomicInteger();
    AtomicInteger handled = new AtomicInteger();
    CountDownLatch done = new CountDownLatch(3);
    PeriodicScheduler executor = new PeriodicScheduler(2, daemonFactory("test-scheduler"), (context, error) ->
      handled.incrementAndGet()
    );
    try {
      ScheduledFuture<?> future = executor.scheduleAtFixedRate(
        () -> {
          int n = executions.incrementAndGet();
          done.countDown();
          if (n == 1) {
            throw new IllegalStateException("boom");
          }
        },
        0L,
        1L,
        TimeUnit.MILLISECONDS
      );
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(executions.get()).isGreaterThanOrEqualTo(3);
      assertThat(handled.get()).isGreaterThanOrEqualTo(1);
      future.cancel(true);
    } finally {
      shutdownAndAwait(executor);
    }
  }

  /** Records each link delay scheduled by {@link PeriodicScheduler} and dispatches immediately. */
  private static final class RecordingScheduler extends PeriodicScheduler {

    private final List<Long> delaysNanos = new CopyOnWriteArrayList<>();

    private RecordingScheduler(int corePoolSize, LongSupplier nanoSource) {
      super(corePoolSize, daemonFactory("recording-scheduler"), nanoSource);
      setKeepAliveTime(1, TimeUnit.SECONDS);
      allowCoreThreadTimeOut(true);
    }

    @Override
    @NonNull
    public ScheduledFuture<?> schedule(@NonNull Runnable command, long delay, @NonNull TimeUnit unit) {
      if (command instanceof PeriodicChain) {
        delaysNanos.add(unit.toNanos(delay));
      }
      return super.schedule(command, 0L, TimeUnit.NANOSECONDS);
    }

    private List<Long> recordedDelaysNanos() {
      return List.copyOf(delaysNanos);
    }
  }
}
