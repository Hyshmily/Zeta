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
package io.github.hyshmily.zeta.sync.dispatcher;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.testkit.sync.RecordingExecutor;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Delayed;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link KeyDispatcher} covering close semantics, close-versus-admission publication
 * races, queue retirement, rejection recovery, and active-key cleanup.
 */
@ZetaUnitTest
class KeyDispatcherLifecycleAndCloseTest {

  @Test
  void submit_afterClose_shouldDropTask() {
    RecordingExecutor recording = RecordingExecutor.manual();
    ScheduledAdapter scheduler = new ScheduledAdapter(recording);
    KeyDispatcher<Runnable> dispatcher = newDispatcher(scheduler, "after-close", 0L, () -> fixedRandom(0L));
    AtomicBoolean ran = new AtomicBoolean();
    try {
      dispatcher.close();

      assertThat(dispatcher.isClosed()).isTrue();
      assertThat(dispatcher.submit("key", () -> ran.set(true), 1, true)).isFalse();
      assertThat(recording.submittedCount()).isZero();
      assertThat(dispatcher.queueCount()).isZero();
      assertThat(dispatcher.globalPendingUnits()).isZero();
      assertThat(ran).isFalse();
    } finally {
      dispatcher.close();
      scheduler.shutdownNow();
      recording.close();
    }
  }

  /**
   * Stops queued tasks from running after {@code close()}, even while an earlier key's cycle is
   * executing on a worker thread and the later key's task is already queued on the executor.
   */
  @Test
  void close_shouldStopAllQueues() throws Exception {
    RecordingExecutor recording = RecordingExecutor.manual();
    ScheduledAdapter scheduler = new ScheduledAdapter(recording);
    KeyDispatcher<Runnable> dispatcher = newDispatcher(scheduler, "close-stop", 0L, () -> fixedRandom(0L));
    ExecutorService key1Pool = Executors.newSingleThreadExecutor();
    AtomicBoolean task2Ran = new AtomicBoolean();
    try (RaceGate gate = new RaceGate()) {
      assertThat(dispatcher.submit("key1", () -> gate.arriveAndWait("key1-running"), 1, false)).isTrue();
      Future<?> key1Execution = key1Pool.submit(recording::runNext);
      gate.awaitArrivals("key1-running", 1);

      // key2 is queued on the executor before close() runs and never starts beforehand.
      assertThat(dispatcher.submit("key2", () -> task2Ran.set(true), 1, false)).isTrue();
      assertThat(recording.pendingCount()).isEqualTo(1);

      dispatcher.close();
      assertThat(dispatcher.isClosed()).isTrue();
      assertThat(dispatcher.queueCount()).isZero();
      assertThat(dispatcher.globalPendingUnits()).isZero();

      gate.release("key1-running");
      key1Execution.get(5, TimeUnit.SECONDS);
      recording.runAll();

      assertThat(task2Ran).isFalse();
      assertThat(dispatcher.queueCount()).isZero();
      recording.assertNoErrors();
    } finally {
      dispatcher.close();
      shutdownAndAwait(key1Pool);
      scheduler.shutdownNow();
      recording.close();
    }
  }

  @Test
  void close_cancelsParkedJitterFutureAndClearsActiveKeys() {
    RecordingExecutor recording = RecordingExecutor.manual();
    ScheduledAdapter scheduler = new ScheduledAdapter(recording);
    KeyDispatcher<Runnable> dispatcher = newDispatcher(scheduler, "close-jitter", 100L, () -> fixedRandom(50L));
    List<Object> activeKeys = new ArrayList<>();
    AtomicBoolean ran = new AtomicBoolean();
    try {
      assertThat(dispatcher.submit("key", () -> ran.set(true), 1, true)).isTrue();
      dispatcher.forEachActiveKey(activeKeys::add);
      assertThat(activeKeys).containsExactly("key");
      assertThat(dispatcher.queueCount()).isEqualTo(1);
      assertThat(dispatcher.globalPendingUnits()).isEqualTo(1L);

      dispatcher.close();

      assertThat(dispatcher.isClosed()).isTrue();
      assertThat(dispatcher.queueCount()).isZero();
      assertThat(dispatcher.globalPendingUnits()).isZero();
      assertThat(scheduler.scheduledFutures()).allMatch(ScheduledFuture::isCancelled);
      recording.runAll();
      assertThat(ran).isFalse();
    } finally {
      dispatcher.close();
      scheduler.shutdownNow();
      recording.close();
    }
  }

  @Test
  void close_racingTheFirstExecutorAdmission_shouldRefuseAndPublishNoWorker() throws Exception {
    ExecutorService callers = Executors.newSingleThreadExecutor();
    ExecutorService closer = Executors.newSingleThreadExecutor();
    try (RaceGate gate = new RaceGate()) {
      BlockingFirstAcceptingScheduler blocking = new BlockingFirstAcceptingScheduler(gate);
      KeyDispatcher<Runnable> dispatcher = newDispatcher(blocking, "close-race", 0L, () -> fixedRandom(0L));
      try {
        Future<Boolean> accepted = callers.submit(() -> dispatcher.submit("key", () -> {}, 1, false));
        gate.awaitArrivals("first-admit", 1);

        Future<?> closing = closer.submit(dispatcher::close);
        Await.until(dispatcher::isClosed);
        gate.release("first-admit");
        closing.get(5, TimeUnit.SECONDS);

        assertThat(accepted.get(5, TimeUnit.SECONDS)).isFalse();
        assertThat(dispatcher.queueCount()).isZero();
        assertThat(dispatcher.globalPendingUnits()).isZero();
      } finally {
        dispatcher.close();
        shutdownAndAwait(blocking);
      }
    } finally {
      shutdownAndAwait(callers);
      shutdownAndAwait(closer);
    }
  }

  @Test
  void close_racingAStartedFirstCycle_shouldReportAccepted() throws Exception {
    ExecutorService callers = Executors.newSingleThreadExecutor();
    ExecutorService closer = Executors.newSingleThreadExecutor();
    try (RaceGate gate = new RaceGate()) {
      StartedFirstCycleScheduler started = new StartedFirstCycleScheduler(gate);
      KeyDispatcher<Runnable> dispatcher = new KeyDispatcher<>(
        started,
        "close-race-started",
        batch -> gate.arriveAndWait("batch-entered"),
        KeyDispatcher.DEFAULT_MAX_QUEUE_PER_KEY,
        KeyDispatcher.DEFAULT_MAX_TASKS_PER_CYCLE,
        KeyDispatcher.DEFAULT_MAX_GLOBAL_PENDING_UNITS,
        0L,
        () -> fixedRandom(0L)
      );
      started.observeCloseVia(dispatcher);
      Future<?> closeTask = closer.submit(() -> {
        gate.awaitArrivals("batch-entered", 1);
        dispatcher.close();
      });
      try {
        Future<Boolean> accepted = callers.submit(() -> dispatcher.submit("key", () -> {}, 1, false));

        assertThat(accepted.get(5, TimeUnit.SECONDS)).isTrue();
        assertThat(gate.arrivals("batch-entered")).isEqualTo(1);
        closeTask.get(5, TimeUnit.SECONDS);
      } finally {
        gate.release("batch-entered");
        dispatcher.close();
        shutdownAndAwait(started);
      }
    } finally {
      shutdownAndAwait(closer);
      shutdownAndAwait(callers);
    }
  }

  @Test
  void scheduleNext_whenQueueEmpty_shouldRemoveKey() {
    RecordingExecutor recording = RecordingExecutor.manual();
    ScheduledAdapter scheduler = new ScheduledAdapter(recording);
    KeyDispatcher<Runnable> dispatcher = newDispatcher(scheduler, "cleanup", 0L, () -> fixedRandom(0L));
    AtomicBoolean ran = new AtomicBoolean();
    try {
      assertThat(dispatcher.submit("key1", () -> ran.set(true), 1, true)).isTrue();
      assertThat(dispatcher.queueCount()).isEqualTo(1);

      recording.runAll();

      assertThat(ran).isTrue();
      assertThat(dispatcher.queueCount()).isZero();
      assertThat(dispatcher.globalPendingUnits()).isZero();
    } finally {
      dispatcher.close();
      scheduler.shutdownNow();
      recording.close();
    }
  }

  @Test
  void runTask_withRejectedExecution_shouldDropWithTheRetiredWorker() {
    RecordingExecutor recording = RecordingExecutor.manual().rejectAt(0);
    ScheduledAdapter scheduler = new ScheduledAdapter(recording);
    KeyDispatcher<Runnable> dispatcher = newDispatcher(scheduler, "rejecting", 0L, () -> fixedRandom(0L));
    List<Integer> order = new ArrayList<>();
    try {
      assertThat(dispatcher.submit("key", () -> order.add(1), 1, true)).isFalse();
      assertThat(dispatcher.queueCount()).isZero();
      assertThat(dispatcher.globalPendingUnits()).isZero();

      assertThat(dispatcher.submit("key", () -> order.add(2), 1, true)).isTrue();
      recording.runAll();

      assertThat(order).containsExactly(2);
      assertThat(dispatcher.queueCount()).isZero();
      assertThat(dispatcher.globalPendingUnits()).isZero();
    } finally {
      dispatcher.close();
      scheduler.shutdownNow();
      recording.close();
    }
  }

  @Test
  void runTask_whenJitterAndFallbackAreRejected_shouldRetireWorkerAndAcceptFreshSubmission() {
    RecordingExecutor recording = RecordingExecutor.manual().rejectAt(0);
    ScheduledAdapter scheduler = new ScheduledAdapter(recording).rejectScheduleCalls(1);
    KeyDispatcher<Runnable> dispatcher = newDispatcher(scheduler, "twice-reject", 50L, () -> fixedRandom(25L));
    AtomicBoolean dropped = new AtomicBoolean();
    AtomicBoolean fresh = new AtomicBoolean();
    try {
      assertThat(dispatcher.submit("key", () -> dropped.set(true), 1, true)).isFalse();
      assertThat(dispatcher.queueCount()).isZero();
      assertThat(dispatcher.globalPendingUnits()).isZero();

      assertThat(dispatcher.submit("key", () -> fresh.set(true), 1, true)).isTrue();
      recording.runAll();

      assertThat(dropped).isFalse();
      assertThat(fresh).isTrue();
      assertThat(dispatcher.queueCount()).isZero();
    } finally {
      dispatcher.close();
      scheduler.shutdownNow();
      recording.close();
    }
  }

  @Test
  void runTask_whenContinuationIsRejected_shouldRetireWorkerAndReleaseWeight() {
    RecordingExecutor recording = RecordingExecutor.manual().rejectAt(1);
    ScheduledAdapter scheduler = new ScheduledAdapter(recording);
    KeyDispatcher<Runnable> dispatcher = new KeyDispatcher<>(
      scheduler,
      "continuation-reject",
      batch -> batch.forEach(Runnable::run),
      KeyDispatcher.DEFAULT_MAX_QUEUE_PER_KEY,
      1,
      KeyDispatcher.DEFAULT_MAX_GLOBAL_PENDING_UNITS,
      0L,
      () -> fixedRandom(0L)
    );
    AtomicBoolean firstRan = new AtomicBoolean();
    AtomicBoolean secondRan = new AtomicBoolean();
    AtomicBoolean freshRan = new AtomicBoolean();
    try {
      assertThat(dispatcher.submit("key", () -> firstRan.set(true), 1, false)).isTrue();
      assertThat(dispatcher.submit("key", () -> secondRan.set(true), 3, false)).isTrue();
      assertThat(dispatcher.globalPendingUnits()).isEqualTo(4L);

      recording.runNext();

      assertThat(firstRan).isTrue();
      assertThat(secondRan).isFalse();
      assertThat(dispatcher.queueCount()).isZero();
      assertThat(dispatcher.globalPendingUnits()).isZero();

      assertThat(dispatcher.submit("key", () -> freshRan.set(true), 1, false)).isTrue();
      recording.runAll();
      assertThat(freshRan).isTrue();
    } finally {
      dispatcher.close();
      scheduler.shutdownNow();
      recording.close();
    }
  }

  @Test
  void submit_concurrentWithRefusedFirstCycle_shouldNotLoseTheSecondTask() throws Exception {
    ExecutorService callers = Executors.newFixedThreadPool(2);
    try (RaceGate gate = new RaceGate()) {
      BlockingFirstRejectingScheduler blocking = new BlockingFirstRejectingScheduler(gate);
      KeyDispatcher<Runnable> dispatcher = newDispatcher(blocking, "blocking-reject", 0L, () -> fixedRandom(0L));
      CountDownLatch secondStarted = new CountDownLatch(1);
      CountDownLatch secondRan = new CountDownLatch(1);
      AtomicReference<Thread> secondThread = new AtomicReference<>();
      try {
        Future<Boolean> rejected = callers.submit(() -> dispatcher.submit("key", () -> {}, 1, false));
        gate.awaitArrivals("first-reject", 1);

        Future<Boolean> accepted = callers.submit(() -> {
          secondThread.set(Thread.currentThread());
          secondStarted.countDown();
          return dispatcher.submit("key", secondRan::countDown, 1, false);
        });
        assertThat(secondStarted.await(5, TimeUnit.SECONDS)).isTrue();
        Await.until(() -> {
          Thread thread = secondThread.get();
          return thread != null && thread.getState() == Thread.State.BLOCKED;
        });

        gate.release("first-reject");

        assertThat(rejected.get(5, TimeUnit.SECONDS)).isFalse();
        assertThat(accepted.get(5, TimeUnit.SECONDS)).isTrue();
        assertThat(secondRan.await(5, TimeUnit.SECONDS)).isTrue();
      } finally {
        dispatcher.close();
        shutdownAndAwait(blocking);
      }
    } finally {
      shutdownAndAwait(callers);
    }
  }

  private static KeyDispatcher<Runnable> newDispatcher(
    ScheduledExecutorService executor,
    String name,
    long jitterMs,
    Supplier<RandomGenerator> randomSource
  ) {
    return new KeyDispatcher<>(
      executor,
      name,
      batch -> batch.forEach(Runnable::run),
      KeyDispatcher.DEFAULT_MAX_QUEUE_PER_KEY,
      KeyDispatcher.DEFAULT_MAX_TASKS_PER_CYCLE,
      KeyDispatcher.DEFAULT_MAX_GLOBAL_PENDING_UNITS,
      jitterMs,
      randomSource
    );
  }

  private static RandomGenerator fixedRandom(long value) {
    return new RandomGenerator() {
      @Override
      public long nextLong() {
        return value;
      }

      @Override
      public long nextLong(long bound) {
        return value;
      }
    };
  }

  private static void shutdownAndAwait(ExecutorService pool) {
    pool.shutdownNow();
    try {
      pool.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /** Adapts a {@link RecordingExecutor} to {@link ScheduledExecutorService} without spawning threads. */
  private static final class ScheduledAdapter extends AbstractExecutorService implements ScheduledExecutorService {

    private final List<ScheduledFuture<?>> scheduledFutures = new ArrayList<>();
    private final AtomicInteger scheduleRejections = new AtomicInteger();
    private final RecordingExecutor delegate;
    private volatile boolean shutdown;

    private ScheduledAdapter(RecordingExecutor delegate) {
      this.delegate = delegate;
    }

    private ScheduledAdapter rejectScheduleCalls(int count) {
      scheduleRejections.set(count);
      return this;
    }

    @Override
    public void execute(@NonNull Runnable command) {
      delegate.execute(command);
    }

    @Override
    @NonNull
    public ScheduledFuture<?> schedule(@NonNull Runnable command, long delay, @NonNull TimeUnit unit) {
      if (scheduleRejections.getAndDecrement() > 0) {
        throw new RejectedExecutionException("Scheduled rejection");
      }
      ScheduledTask<Void> task = new ScheduledTask<>(command, null, unit.toNanos(Math.max(0L, delay)));
      scheduledFutures.add(task);
      delegate.execute(task);
      return task;
    }

    @Override
    @NonNull
    public <V> ScheduledFuture<V> schedule(@NonNull Callable<V> callable, long delay, @NonNull TimeUnit unit) {
      throw new UnsupportedOperationException();
    }

    @Override
    @NonNull
    public ScheduledFuture<?> scheduleAtFixedRate(
      @NonNull Runnable command,
      long initialDelay,
      long period,
      @NonNull TimeUnit unit
    ) {
      throw new UnsupportedOperationException();
    }

    @Override
    @NonNull
    public ScheduledFuture<?> scheduleWithFixedDelay(
      @NonNull Runnable command,
      long initialDelay,
      long delay,
      @NonNull TimeUnit unit
    ) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void shutdown() {
      shutdown = true;
    }

    @Override
    @NonNull
    public List<Runnable> shutdownNow() {
      shutdown = true;
      return List.of();
    }

    @Override
    public boolean isShutdown() {
      return shutdown;
    }

    @Override
    public boolean isTerminated() {
      return shutdown;
    }

    @Override
    public boolean awaitTermination(long timeout, @NonNull TimeUnit unit) {
      return shutdown;
    }

    private List<ScheduledFuture<?>> scheduledFutures() {
      return List.copyOf(scheduledFutures);
    }
  }

  private static final class ScheduledTask<V> extends FutureTask<V> implements ScheduledFuture<V> {

    private final long delayNanos;

    private ScheduledTask(Runnable runnable, @Nullable V result, long delayNanos) {
      super(runnable, result);
      this.delayNanos = delayNanos;
    }

    @Override
    public long getDelay(@NonNull TimeUnit unit) {
      return unit.convert(delayNanos, TimeUnit.NANOSECONDS);
    }

    @Override
    public int compareTo(@NonNull Delayed other) {
      return Long.compare(delayNanos, other.getDelay(TimeUnit.NANOSECONDS));
    }
  }

  private static final class BlockingFirstAcceptingScheduler extends ScheduledThreadPoolExecutor {

    private final AtomicInteger submissions = new AtomicInteger();
    private final RaceGate gate;

    private BlockingFirstAcceptingScheduler(RaceGate gate) {
      super(1);
      this.gate = gate;
    }

    @Override
    public void execute(Runnable command) {
      if (submissions.getAndIncrement() == 0) {
        gate.arriveAndWait("first-admit");
      }
      super.execute(command);
    }
  }

  private static final class BlockingFirstRejectingScheduler extends ScheduledThreadPoolExecutor {

    private final AtomicInteger submissions = new AtomicInteger();
    private final RaceGate gate;

    private BlockingFirstRejectingScheduler(RaceGate gate) {
      super(2);
      this.gate = gate;
    }

    @Override
    public void execute(Runnable command) {
      if (submissions.getAndIncrement() == 0) {
        gate.arriveAndWait("first-reject");
        throw new RejectedExecutionException("first admission refused");
      }
      super.execute(command);
    }
  }

  private static final class StartedFirstCycleScheduler extends ScheduledThreadPoolExecutor {

    private volatile @Nullable KeyDispatcher<?> owner;
    private final RaceGate gate;

    private StartedFirstCycleScheduler(RaceGate gate) {
      super(2);
      this.gate = gate;
    }

    private void observeCloseVia(KeyDispatcher<?> owner) {
      this.owner = owner;
    }

    @Override
    public void execute(Runnable command) {
      super.execute(command);
      gate.awaitArrivals("batch-entered", 1);
      KeyDispatcher<?> dispatcher = owner;
      if (dispatcher != null) {
        Await.until(dispatcher::isClosed);
      }
    }
  }
}
