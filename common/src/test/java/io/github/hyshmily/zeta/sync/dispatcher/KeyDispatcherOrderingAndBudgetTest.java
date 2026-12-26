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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Delayed;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;
import java.util.stream.IntStream;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Tests for {@link KeyDispatcher} covering constructor bounds, per-key FIFO ordering, batch
 * folding, cycle yield, jitter delay, global budget settlement, fatal error retirement, and
 * interrupt restoration.
 */
@ZetaUnitTest
class KeyDispatcherOrderingAndBudgetTest {

  private ManualScheduler scheduler;
  private KeyDispatcher<Runnable> dispatcher;

  @BeforeEach
  void setUp() {
    scheduler = new ManualScheduler();
    dispatcher = newDispatcher(
      scheduler,
      "ordering",
      KeyDispatcher.DEFAULT_MAX_QUEUE_PER_KEY,
      KeyDispatcher.DEFAULT_MAX_TASKS_PER_CYCLE,
      KeyDispatcher.DEFAULT_MAX_GLOBAL_PENDING_UNITS,
      0L,
      () -> fixedRandom(0L)
    );
  }

  @AfterEach
  void tearDown() {
    dispatcher.close();
    scheduler.shutdownNow();
  }

  @ParameterizedTest
  @CsvSource({ "0, 1, 100, maxQueuePerKey", "1, 0, 100, maxTasksPerCycle", "1, 1, 0, maxGlobalPendingUnits" })
  void constructorRejectsNonPositiveBounds(
    int maxQueuePerKey,
    int maxTasksPerCycle,
    long maxGlobalPendingUnits,
    String expectedField
  ) {
    assertThatThrownBy(() ->
      newDispatcher(scheduler, "bad", maxQueuePerKey, maxTasksPerCycle, maxGlobalPendingUnits, 0L, () ->
        fixedRandom(0L)
      )
    )
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining(expectedField);
  }

  @Test
  void submit_basic_shouldExecuteTask() {
    AtomicBoolean ran = new AtomicBoolean();

    assertThat(dispatcher.submit("key", () -> ran.set(true), 1, true)).isTrue();
    assertThat(dispatcher.globalPendingUnits()).isEqualTo(1L);
    assertThat(dispatcher.queueCount()).isEqualTo(1);

    scheduler.runAll();

    assertThat(ran).isTrue();
    assertThat(dispatcher.globalPendingUnits()).isZero();
    assertThat(dispatcher.queueCount()).isZero();
  }

  @Test
  void submit_sameKey_shouldExecuteInFifoOrder() {
    List<Integer> order = new ArrayList<>();

    assertThat(dispatcher.submit("key", () -> order.add(0), 1, true)).isTrue();
    assertThat(dispatcher.submit("key", () -> order.add(1), 1, true)).isTrue();
    scheduler.runAll();

    assertThat(order).containsExactly(0, 1);
  }

  @Test
  void submit_differentKeys_shouldExecuteInParallel() throws Exception {
    ScheduledExecutorService pool = Executors.newScheduledThreadPool(2);
    KeyDispatcher<Runnable> parallel = newDispatcher(
      pool,
      "parallel",
      KeyDispatcher.DEFAULT_MAX_QUEUE_PER_KEY,
      KeyDispatcher.DEFAULT_MAX_TASKS_PER_CYCLE,
      KeyDispatcher.DEFAULT_MAX_GLOBAL_PENDING_UNITS,
      0L,
      () -> fixedRandom(0L)
    );
    CountDownLatch key2Done = new CountDownLatch(1);
    try (RaceGate gate = new RaceGate()) {
      assertThat(parallel.submit("key1", () -> gate.arriveAndWait("key1-hold"), 1, false)).isTrue();
      gate.awaitArrivals("key1-hold", 1);

      assertThat(parallel.submit("key2", key2Done::countDown, 1, false)).isTrue();
      assertThat(key2Done.await(5, TimeUnit.SECONDS)).isTrue();

      gate.release("key1-hold");
      Await.until(() -> parallel.globalPendingUnits() == 0L && parallel.queueCount() == 0);
    } finally {
      parallel.close();
      shutdownAndAwait(pool);
    }
  }

  @Test
  void submit_keyQueueFull_shouldRejectTask() throws Exception {
    ScheduledExecutorService pool = Executors.newScheduledThreadPool(2);
    KeyDispatcher<Runnable> bounded = newDispatcher(
      pool,
      "bounded",
      1,
      KeyDispatcher.DEFAULT_MAX_TASKS_PER_CYCLE,
      KeyDispatcher.DEFAULT_MAX_GLOBAL_PENDING_UNITS,
      0L,
      () -> fixedRandom(0L)
    );
    AtomicBoolean task3Ran = new AtomicBoolean();
    CountDownLatch task2Done = new CountDownLatch(1);
    try (RaceGate gate = new RaceGate()) {
      assertThat(bounded.submit("key1", () -> gate.arriveAndWait("task1-run"), 1, false)).isTrue();
      gate.awaitArrivals("task1-run", 1);

      assertThat(bounded.submit("key1", task2Done::countDown, 1, false)).isTrue();
      assertThat(bounded.submit("key1", () -> task3Ran.set(true), 1, false)).isFalse();

      gate.release("task1-run");
      assertThat(task2Done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(task3Ran).isFalse();
      Await.until(() -> bounded.globalPendingUnits() == 0L && bounded.queueCount() == 0);
    } finally {
      bounded.close();
      shutdownAndAwait(pool);
    }
  }

  @Test
  void submit_firstTaskStillPending_shouldCountAgainstThePerKeyBound() {
    try (
      KeyDispatcher<Runnable> jittered = newDispatcher(
        scheduler,
        "jitter-bound",
        1,
        KeyDispatcher.DEFAULT_MAX_TASKS_PER_CYCLE,
        KeyDispatcher.DEFAULT_MAX_GLOBAL_PENDING_UNITS,
        5_000L,
        () -> fixedRandom(250L)
      )
    ) {
      assertThat(jittered.submit("key", () -> {}, 1, true)).isTrue();
      assertThat(jittered.submit("key", () -> {}, 1, true)).isFalse();
      assertThat(scheduler.scheduledDelaysMs()).containsExactly(250L);
    }
  }

  @Test
  void submit_weightExceedingGlobalCap_shouldRejectWithoutOverflow() {
    try (
      KeyDispatcher<Runnable> tinyCap = newDispatcher(scheduler, "tiny", 1, 1, 1L, 0L, () -> fixedRandom(0L));
      KeyDispatcher<Runnable> maxCap = newDispatcher(scheduler, "max", 1, 1, Long.MAX_VALUE, 0L, () -> fixedRandom(0L))
    ) {
      assertThat(tinyCap.submit("key", () -> {}, Integer.MAX_VALUE, false)).isFalse();
      assertThat(tinyCap.globalPendingUnits()).isZero();
      assertThat(maxCap.submit("key", () -> {}, Integer.MAX_VALUE, false)).isTrue();
      assertThat(maxCap.globalPendingUnits()).isEqualTo(Integer.MAX_VALUE);
    }
  }

  @Test
  void submit_sameKeyBurst_shouldFoldIntoSingleBatch() {
    int taskCount = 32;
    AtomicInteger ran = new AtomicInteger();

    for (int i = 0; i < taskCount; i++) {
      assertThat(dispatcher.submit("key", ran::incrementAndGet, 1, true)).isTrue();
    }
    scheduler.runAll();

    assertThat(ran).hasValue(taskCount);
    assertThat(scheduler.executeCount()).isEqualTo(1);
    assertThat(dispatcher.globalPendingUnits()).isZero();
    assertThat(dispatcher.queueCount()).isZero();
  }

  @Test
  void submit_maxTasksPerCycle_shouldSplitBatchesAndYield() {
    List<Integer> batchSizes = new ArrayList<>();
    try (
      KeyDispatcher<Runnable> batched = new KeyDispatcher<>(
        scheduler,
        "yield",
        batch -> {
          batchSizes.add(batch.size());
          batch.forEach(Runnable::run);
        },
        KeyDispatcher.DEFAULT_MAX_QUEUE_PER_KEY,
        8,
        KeyDispatcher.DEFAULT_MAX_GLOBAL_PENDING_UNITS,
        0L,
        () -> fixedRandom(0L)
      )
    ) {
      for (int i = 0; i < 20; i++) {
        assertThat(batched.submit("key", () -> {}, 1, true)).isTrue();
      }
      scheduler.runAll();

      assertThat(batchSizes).containsExactly(8, 8, 4);
      assertThat(scheduler.executeCount()).isEqualTo(3);
      assertThat(batched.globalPendingUnits()).isZero();
      assertThat(batched.queueCount()).isZero();
    }
  }

  @Test
  void submit_batch_shouldPreserveFifoOrderAcrossCycles() {
    int taskCount = 70;
    List<Integer> order = new CopyOnWriteArrayList<>();

    for (int i = 0; i < taskCount; i++) {
      int value = i;
      assertThat(dispatcher.submit("key", () -> order.add(value), 1, true)).isTrue();
    }
    scheduler.runAll();

    assertThat(order).containsExactlyElementsOf(IntStream.range(0, taskCount).boxed().toList());
  }

  @Test
  void submit_singleTask_shouldUseSingleExecutorSubmission() {
    AtomicBoolean ran = new AtomicBoolean();

    assertThat(dispatcher.submit("key", () -> ran.set(true), 1, true)).isTrue();
    scheduler.runAll();

    assertThat(ran).isTrue();
    assertThat(scheduler.executeCount()).isEqualTo(1);
    assertThat(dispatcher.queueCount()).isZero();
  }

  @Test
  void submit_withJitter_shouldParkOnScheduleAndFallbackOnZeroDelay() {
    KeyDispatcher<Runnable> parked = newDispatcher(
      scheduler,
      "jitter-park",
      KeyDispatcher.DEFAULT_MAX_QUEUE_PER_KEY,
      KeyDispatcher.DEFAULT_MAX_TASKS_PER_CYCLE,
      50_000L,
      150L,
      () -> fixedRandom(75L)
    );
    ManualScheduler zeroScheduler = new ManualScheduler();
    KeyDispatcher<Runnable> zeroDelay = newDispatcher(
      zeroScheduler,
      "jitter-zero",
      KeyDispatcher.DEFAULT_MAX_QUEUE_PER_KEY,
      KeyDispatcher.DEFAULT_MAX_TASKS_PER_CYCLE,
      50_000L,
      150L,
      () -> fixedRandom(0L)
    );
    AtomicBoolean ran = new AtomicBoolean();
    try {
      assertThat(parked.submit("key", () -> ran.set(true), 1, true)).isTrue();
      assertThat(ran).isFalse();
      assertThat(scheduler.scheduledDelaysMs()).containsExactly(75L);
      assertThat(scheduler.executeCount()).isZero();

      scheduler.runAll();
      assertThat(ran).isTrue();
      assertThat(scheduler.executeCount()).isZero();
      assertThat(parked.queueCount()).isZero();

      assertThat(zeroDelay.submit("key", () -> {}, 1, true)).isTrue();
      assertThat(zeroScheduler.scheduledDelaysMs()).isEmpty();
      assertThat(zeroScheduler.executeCount()).isEqualTo(1);
      zeroScheduler.runAll();
    } finally {
      parked.close();
      zeroDelay.close();
      zeroScheduler.shutdownNow();
    }
  }

  @Test
  void submit_withJitter_shouldPreserveFifoOrder() {
    int taskCount = 70;
    List<Integer> order = new ArrayList<>();
    try (
      KeyDispatcher<Runnable> jittered = newDispatcher(
        scheduler,
        "jitter-fifo",
        KeyDispatcher.DEFAULT_MAX_QUEUE_PER_KEY,
        KeyDispatcher.DEFAULT_MAX_TASKS_PER_CYCLE,
        50_000L,
        50L,
        () -> fixedRandom(25L)
      )
    ) {
      for (int i = 0; i < taskCount; i++) {
        int value = i;
        assertThat(jittered.submit("key", () -> order.add(value), 1, true)).isTrue();
      }
      scheduler.runAll();

      assertThat(order).containsExactlyElementsOf(IntStream.range(0, taskCount).boxed().toList());
    }
  }

  @Test
  void submit_globalCap_shouldDropAndRecoverAfterDrain() {
    AtomicBoolean task2Ran = new AtomicBoolean();
    AtomicBoolean task3Ran = new AtomicBoolean();
    try (
      KeyDispatcher<Runnable> capped = newDispatcher(
        scheduler,
        "capped",
        KeyDispatcher.DEFAULT_MAX_QUEUE_PER_KEY,
        KeyDispatcher.DEFAULT_MAX_TASKS_PER_CYCLE,
        1L,
        0L,
        () -> fixedRandom(0L)
      )
    ) {
      assertThat(capped.submit("key", () -> {}, 1, true)).isTrue();
      assertThat(capped.submit("key", () -> task2Ran.set(true), 1, true)).isFalse();

      scheduler.runAll();
      assertThat(capped.globalPendingUnits()).isZero();

      assertThat(capped.submit("key", () -> task3Ran.set(true), 1, true)).isTrue();
      scheduler.runAll();

      assertThat(task2Ran).isFalse();
      assertThat(task3Ran).isTrue();
    }
  }

  @Test
  void submit_midBatch_shouldChargeWholeBatchUntilSettled() {
    AtomicBoolean droppedRan = new AtomicBoolean();
    AtomicBoolean acceptedMidBatch = new AtomicBoolean(true);
    AtomicLong midBatchUnits = new AtomicLong();
    try (
      KeyDispatcher<Runnable> capped = newDispatcher(
        scheduler,
        "batch-settle",
        KeyDispatcher.DEFAULT_MAX_QUEUE_PER_KEY,
        KeyDispatcher.DEFAULT_MAX_TASKS_PER_CYCLE,
        3L,
        0L,
        () -> fixedRandom(0L)
      )
    ) {
      // Seed t1 so it completes first, then queues t2 and t3 as the next two-unit batch.
      assertThat(
        capped.submit(
          "key",
          () -> {
            assertThat(
              capped.submit(
                "key",
                () -> {
                  midBatchUnits.set(capped.globalPendingUnits());
                  acceptedMidBatch.set(capped.submit("key", () -> droppedRan.set(true), 2, true));
                },
                1,
                true
              )
            ).isTrue();
            assertThat(capped.submit("key", () -> {}, 1, true)).isTrue();
          },
          1,
          true
        )
      ).isTrue();

      assertThat(scheduler.runNext()).isTrue();
      assertThat(capped.globalPendingUnits()).isEqualTo(2L);

      assertThat(scheduler.runNext()).isTrue();
      assertThat(midBatchUnits).hasValue(2L);
      assertThat(acceptedMidBatch).isFalse();
      assertThat(droppedRan).isFalse();
      assertThat(capped.globalPendingUnits()).isZero();

      assertThat(capped.submit("key", () -> {}, 3, true)).isTrue();
      scheduler.runAll();
      assertThat(capped.globalPendingUnits()).isZero();
    }
  }

  @Test
  void submit_consumerThrows_shouldReleaseBatchWeightInFinally() {
    AtomicBoolean nextRan = new AtomicBoolean();
    try (
      KeyDispatcher<Runnable> capped = newDispatcher(
        scheduler,
        "throwing",
        KeyDispatcher.DEFAULT_MAX_QUEUE_PER_KEY,
        KeyDispatcher.DEFAULT_MAX_TASKS_PER_CYCLE,
        1L,
        0L,
        () -> fixedRandom(0L)
      )
    ) {
      assertThat(
        capped.submit(
          "key",
          () -> {
            throw new IllegalStateException("boom");
          },
          1,
          true
        )
      ).isTrue();
      scheduler.runAll();

      assertThat(capped.globalPendingUnits()).isZero();
      assertThat(capped.submit("key", () -> nextRan.set(true), 1, true)).isTrue();
      scheduler.runAll();
      assertThat(nextRan).isTrue();
    }
  }

  @Test
  void submit_weighted_shouldChargeByWeightAndDropWhenOccupied() {
    AtomicBoolean lightRan = new AtomicBoolean();
    AtomicBoolean secondHeavyRan = new AtomicBoolean();
    try (
      KeyDispatcher<Runnable> capped = newDispatcher(
        scheduler,
        "weighted",
        KeyDispatcher.DEFAULT_MAX_QUEUE_PER_KEY,
        KeyDispatcher.DEFAULT_MAX_TASKS_PER_CYCLE,
        10L,
        0L,
        () -> fixedRandom(0L)
      )
    ) {
      assertThat(capped.submit("key", () -> {}, 10, true)).isTrue();
      assertThat(capped.globalPendingUnits()).isEqualTo(10L);
      assertThat(capped.submit("key", () -> lightRan.set(true), 1, true)).isFalse();

      scheduler.runAll();
      assertThat(capped.globalPendingUnits()).isZero();
      assertThat(lightRan).isFalse();

      assertThat(capped.submit("key", () -> secondHeavyRan.set(true), 10, true)).isTrue();
      scheduler.runAll();
      assertThat(secondHeavyRan).isTrue();
      assertThat(capped.globalPendingUnits()).isZero();
    }
  }

  @Test
  void runTask_fatalError_shouldRetireWorkerReleaseQueuedWeightAndPropagate() {
    AtomicBoolean recovered = new AtomicBoolean();
    assertThat(
      dispatcher.submit(
        "key",
        () -> {
          throw new Error("fatal");
        },
        2,
        false
      )
    ).isTrue();
    assertThat(dispatcher.submit("key", () -> {}, 3, false)).isTrue();
    assertThat(dispatcher.globalPendingUnits()).isEqualTo(5L);

    assertThatThrownBy(scheduler::runNext).isInstanceOf(Error.class).hasMessage("fatal");
    assertThat(dispatcher.queueCount()).isZero();
    assertThat(dispatcher.globalPendingUnits()).isZero();

    assertThat(dispatcher.submit("key", () -> recovered.set(true), 1, false)).isTrue();
    scheduler.runAll();
    assertThat(recovered).isTrue();
  }

  @Test
  void runTask_interruptedCause_shouldRestoreInterruptFlag() {
    boolean interruptedAfter;
    try {
      assertThat(
        dispatcher.submit(
          "key",
          () -> {
            throw new RuntimeException(new InterruptedException("simulated"));
          },
          1,
          false
        )
      ).isTrue();
      scheduler.runAll();
      interruptedAfter = Thread.interrupted();
    } finally {
      Thread.interrupted();
    }

    assertThat(interruptedAfter).isTrue();
    assertThat(dispatcher.globalPendingUnits()).isZero();
    assertThat(dispatcher.queueCount()).isZero();
  }

  @Test
  void submit_nearLongMaxBudget_subtractsWithoutOverflowAndPreservesActiveWorker() {
    try (
      KeyDispatcher<Runnable> capped = newDispatcher(scheduler, "max-budget", 4, 1, Long.MAX_VALUE, 0L, () ->
        fixedRandom(0L)
      )
    ) {
      AtomicInteger ran = new AtomicInteger();
      assertThat(
        capped.submit(
          "key",
          () -> {
            ran.incrementAndGet();
            assertThat(capped.submit("key", ran::incrementAndGet, 1, false)).isTrue();
          },
          Integer.MAX_VALUE,
          false
        )
      ).isTrue();
      assertThat(capped.submit("key", ran::incrementAndGet, Integer.MAX_VALUE, false)).isTrue();
      assertThat(capped.globalPendingUnits()).isEqualTo(2L * Integer.MAX_VALUE);

      scheduler.runAll();

      assertThat(ran).hasValue(3);
      assertThat(capped.globalPendingUnits()).isZero();
      assertThat(capped.queueCount()).isZero();
    }
  }

  private static KeyDispatcher<Runnable> newDispatcher(
    ScheduledExecutorService executor,
    String name,
    int maxQueuePerKey,
    int maxTasksPerCycle,
    long maxGlobalPendingUnits,
    long jitterMs,
    Supplier<RandomGenerator> randomSource
  ) {
    return new KeyDispatcher<>(
      executor,
      name,
      batch -> batch.forEach(Runnable::run),
      maxQueuePerKey,
      maxTasksPerCycle,
      maxGlobalPendingUnits,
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

  private static void shutdownAndAwait(ScheduledExecutorService pool) {
    pool.shutdownNow();
    try {
      pool.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /** Thread-free scheduler capturing submitted and delayed cycles for deterministic stepping. */
  private static final class ManualScheduler extends AbstractExecutorService implements ScheduledExecutorService {

    private final List<Long> scheduledDelaysMs = new ArrayList<>();
    private final Deque<ScheduledTask<?>> queue = new ArrayDeque<>();
    private final AtomicInteger executeCount = new AtomicInteger();
    private volatile boolean shutdown;

    @Override
    public void execute(@NonNull Runnable command) {
      if (shutdown) {
        throw new RejectedExecutionException("ManualScheduler is shut down");
      }
      executeCount.incrementAndGet();
      queue.addLast(new ScheduledTask<>(command, null, 0L));
    }

    @Override
    @NonNull
    public ScheduledFuture<?> schedule(@NonNull Runnable command, long delay, @NonNull TimeUnit unit) {
      if (shutdown) {
        throw new RejectedExecutionException("ManualScheduler is shut down");
      }
      scheduledDelaysMs.add(unit.toMillis(delay));
      ScheduledTask<Void> task = new ScheduledTask<>(command, null, unit.toNanos(Math.max(0L, delay)));
      queue.addLast(task);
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
      List<Runnable> remaining = new ArrayList<>(queue);
      queue.clear();
      return remaining;
    }

    @Override
    public boolean isShutdown() {
      return shutdown;
    }

    @Override
    public boolean isTerminated() {
      return shutdown && queue.isEmpty();
    }

    @Override
    public boolean awaitTermination(long timeout, @NonNull TimeUnit unit) {
      return isTerminated();
    }

    boolean runNext() {
      ScheduledTask<?> task = queue.pollFirst();
      if (task == null) {
        return false;
      }
      if (!task.isCancelled()) {
        task.raw.run();
      }
      return true;
    }

    void runAll() {
      while (runNext()) {
        // Drain queued cycles sequentially.
      }
    }

    int executeCount() {
      return executeCount.get();
    }

    List<Long> scheduledDelaysMs() {
      return List.copyOf(scheduledDelaysMs);
    }
  }

  private static final class ScheduledTask<V> extends FutureTask<V> implements ScheduledFuture<V> {

    private final Runnable raw;
    private final long delayNanos;

    private ScheduledTask(Runnable runnable, @Nullable V result, long delayNanos) {
      super(runnable, result);
      this.raw = runnable;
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
}
