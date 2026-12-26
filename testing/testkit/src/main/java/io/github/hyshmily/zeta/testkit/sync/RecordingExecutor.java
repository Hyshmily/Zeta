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
package io.github.hyshmily.zeta.testkit.sync;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.Nullable;

/**
 * Controllable {@link Executor} for unit and concurrency tests supporting direct execution, manual
 * stepping, fault/rejection injection, optional {@link RaceGate} coordination, and error capture.
 */
public final class RecordingExecutor implements Executor, AutoCloseable {

  /** Task dispatch strategy. */
  public enum Mode {
    DIRECT,
    MANUAL,
  }

  private final Mode mode;
  private final AtomicInteger executed = new AtomicInteger();
  private final AtomicInteger rejected = new AtomicInteger();
  private final AtomicInteger submitted = new AtomicInteger();
  private final Set<Integer> rejectIndexes = ConcurrentHashMap.newKeySet();
  private final ConcurrentLinkedQueue<Runnable> queue = new ConcurrentLinkedQueue<>();
  private final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
  private final ConcurrentHashMap<Integer, RuntimeException> failAtIndex = new ConcurrentHashMap<>();
  private volatile @Nullable GateConfig gateConfig;
  private volatile boolean rejectAll;
  private volatile boolean closed;

  private RecordingExecutor(Mode mode) {
    this.mode = mode;
  }

  /** Creates an executor that runs accepted tasks synchronously on the submitting thread. */
  public static RecordingExecutor direct() {
    return new RecordingExecutor(Mode.DIRECT);
  }

  /** Creates an executor that queues accepted tasks until {@link #runNext()} or {@link #runAll()} runs them. */
  public static RecordingExecutor manual() {
    return new RecordingExecutor(Mode.MANUAL);
  }

  /** Rejects every subsequent submission with {@link RejectedExecutionException}. */
  public RecordingExecutor rejectAll() {
    this.rejectAll = true;
    return this;
  }

  /** Rejects the 0-based submission at {@code index} with {@link RejectedExecutionException}. */
  public RecordingExecutor rejectAt(int index) {
    rejectIndexes.add(index);
    return this;
  }

  /** Injects a default {@link RuntimeException} when executing the 0-based submission at {@code index}. */
  public RecordingExecutor failAt(int index) {
    return failAt(index, new RuntimeException("Injected failure at task " + index));
  }

  /** Injects {@code failure} when executing the 0-based submission at {@code index}. */
  public RecordingExecutor failAt(int index, RuntimeException failure) {
    failAtIndex.put(index, failure);
    return this;
  }

  /** Blocks each task at {@code gate}/{@code point} immediately before execution. */
  public RecordingExecutor withGate(RaceGate gate, String point) {
    this.gateConfig = new GateConfig(gate, point);
    return this;
  }

  @Override
  public void execute(Runnable command) {
    int index = submitted.getAndIncrement();
    if (closed || rejectAll || rejectIndexes.contains(index)) {
      rejected.incrementAndGet();
      throw new RejectedExecutionException("RecordingExecutor rejected task #" + index);
    }
    Runnable task = () -> runTask(index, command);
    if (mode == Mode.DIRECT) {
      task.run();
    } else {
      queue.add(task);
    }
  }

  /** Runs the oldest queued task, returning {@code false} if the queue is empty. */
  public boolean runNext() {
    Runnable task = queue.poll();
    if (task == null) {
      return false;
    }
    task.run();
    return true;
  }

  /** Runs queued tasks in FIFO order until empty and returns the count executed. */
  public int runAll() {
    int count = 0;
    while (runNext()) {
      count++;
    }
    return count;
  }

  /** Returns the number of queued tasks awaiting manual execution. */
  public int pendingCount() {
    return queue.size();
  }

  /** Returns total submissions seen (accepted and rejected). */
  public int submittedCount() {
    return submitted.get();
  }

  /** Returns total tasks started. */
  public int executedCount() {
    return executed.get();
  }

  /** Returns total rejected submissions. */
  public int rejectedCount() {
    return rejected.get();
  }

  /** Returns an immutable snapshot of all captured task failures. */
  public List<Throwable> errors() {
    return List.copyOf(errors);
  }

  /** Throws an {@link AssertionError} if any executed task failed. */
  public void assertNoErrors() {
    List<Throwable> captured = errors();
    if (captured.isEmpty()) {
      return;
    }
    AssertionError failure = new AssertionError(
      "RecordingExecutor captured " + captured.size() + " task failure(s)",
      captured.get(0)
    );
    for (int i = 1; i < captured.size(); i++) {
      failure.addSuppressed(captured.get(i));
    }
    throw failure;
  }

  /** Rejects subsequent submissions without releasing any external {@link RaceGate}. */
  @Override
  public void close() {
    closed = true;
  }

  private void runTask(int index, Runnable command) {
    GateConfig config = gateConfig;
    if (config != null) {
      config.gate.arriveAndWait(config.point);
    }
    executed.incrementAndGet();
    try {
      RuntimeException injected = failAtIndex.get(index);
      if (injected != null) {
        throw injected;
      }
      command.run();
    } catch (Throwable failure) {
      errors.add(failure);
      throw failure;
    }
  }

  private record GateConfig(RaceGate gate, String point) {}
}
