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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.util.Internal;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * Bounded {@link ZetaExecutor} that runs each accepted task on a fresh thread from its
 * {@link ThreadFactory} (intended for virtual threads).
 *
 * <p>Concurrency is capped at {@code maxConcurrency} and total accepted work (active plus queued)
 * is capped at {@code maxConcurrency + queueCapacity}, saturating at {@link Integer#MAX_VALUE}.
 * Excess or post-shutdown submissions fail with {@link RejectedExecutionException}. Running one
 * fresh thread per task eliminates {@link ThreadLocal} carryover and isolates per-task interrupts.
 */
@Internal
public final class BoundedVirtualExecutor implements ZetaExecutor {

  /** Drain budget of {@link #shutdownGracefully()}, matching {@link ElasticThreadPool}. */
  private static final long SHUTDOWN_DRAIN_MILLIS = 3_000L;

  private final int maxConcurrency;
  private final int maxSubmittedTaskCount;
  private final ThreadFactory threadFactory;
  private final @Nullable ZetaErrorListener errorListener;
  private final ReentrantLock lock = new ReentrantLock();
  private final Condition terminated = lock.newCondition();

  @GuardedBy("lock")
  private final Deque<Runnable> queue;

  @GuardedBy("lock")
  private final Set<Thread> activeThreads = new HashSet<>();

  @GuardedBy("lock")
  private int activeCount;

  @GuardedBy("lock")
  private int submittedTasksCount;

  @GuardedBy("lock")
  private boolean shutdown;

  private volatile boolean forceStopped;
  private volatile @Nullable TaskDecorator taskDecorator;

  /**
   * Creates a bounded executor without an error listener; task failures are logged at {@code WARN}.
   *
   * @param maxConcurrency maximum concurrent executing tasks ({@code >= 1})
   * @param queueCapacity  maximum queued tasks beyond {@code maxConcurrency} ({@code >= 0})
   * @param threadFactory  factory creating one fresh thread per executed task
   */
  public BoundedVirtualExecutor(int maxConcurrency, int queueCapacity, ThreadFactory threadFactory) {
    this(maxConcurrency, queueCapacity, threadFactory, null);
  }

  /**
   * Creates a bounded executor reporting uncaught task failures to {@code errorListener}.
   *
   * @param maxConcurrency maximum concurrent executing tasks ({@code >= 1})
   * @param queueCapacity  maximum queued tasks beyond {@code maxConcurrency} ({@code >= 0})
   * @param threadFactory  factory creating one fresh thread per executed task
   * @param errorListener  optional listener receiving uncaught task failures
   */
  public BoundedVirtualExecutor(
    int maxConcurrency,
    int queueCapacity,
    ThreadFactory threadFactory,
    @Nullable ZetaErrorListener errorListener
  ) {
    if (maxConcurrency < 1) {
      throw new IllegalArgumentException("maxConcurrency must be >= 1, but got: " + maxConcurrency);
    }
    if (queueCapacity < 0) {
      throw new IllegalArgumentException("queueCapacity must be >= 0, but got: " + queueCapacity);
    }
    this.threadFactory = Objects.requireNonNull(threadFactory, "threadFactory must not be null");
    this.maxConcurrency = maxConcurrency;
    this.maxSubmittedTaskCount = (int) Math.min((long) maxConcurrency + queueCapacity, Integer.MAX_VALUE);
    this.queue = new ArrayDeque<>(Math.min(queueCapacity, 64));
    this.errorListener = errorListener;
  }

  /**
   * Installs a {@link TaskDecorator} applied on the submitting thread, or {@code null} to clear it.
   *
   * @param taskDecorator the decorator, or {@code null}
   */
  public void setTaskDecorator(@Nullable TaskDecorator taskDecorator) {
    this.taskDecorator = taskDecorator;
  }

  @Override
  public void execute(@NonNull Runnable command) {
    Objects.requireNonNull(command, "command must not be null");
    TaskDecorator decorator = taskDecorator;
    Runnable task = decorator == null ? command : decorator.decorate(command);
    boolean launch;
    lock.lock();
    try {
      if (shutdown) {
        throw new RejectedExecutionException("BoundedVirtualExecutor is shut down");
      }
      if (submittedTasksCount >= maxSubmittedTaskCount) {
        throw new RejectedExecutionException(
          "BoundedVirtualExecutor queue full: submitted=" +
            submittedTasksCount +
            ", max=" +
            maxSubmittedTaskCount +
            ", active=" +
            activeCount +
            "/" +
            maxConcurrency +
            ", queueSize=" +
            queue.size()
        );
      }
      submittedTasksCount++;
      if (activeCount < maxConcurrency) {
        activeCount++;
        launch = true;
      } else {
        queue.addLast(task);
        launch = false;
      }
    } finally {
      lock.unlock();
    }
    if (launch) {
      startWorker(task, true);
    }
  }

  @Override
  public void shutdown() {
    lock.lock();
    try {
      shutdown = true;
      if (activeCount == 0 && queue.isEmpty()) {
        terminated.signalAll();
      }
    } finally {
      lock.unlock();
    }
  }

  @Override
  public List<Runnable> shutdownNow() {
    List<Runnable> drained;
    List<Thread> toInterrupt;
    lock.lock();
    try {
      shutdown = true;
      forceStopped = true;
      if (queue.isEmpty()) {
        drained = List.of();
      } else {
        drained = new ArrayList<>(queue);
        queue.clear();
        submittedTasksCount -= drained.size();
      }
      toInterrupt = activeThreads.isEmpty() ? List.of() : new ArrayList<>(activeThreads);
      if (activeCount == 0) {
        terminated.signalAll();
      }
    } finally {
      lock.unlock();
    }
    for (Thread thread : toInterrupt) {
      thread.interrupt();
    }
    return drained;
  }

  @Override
  public void shutdownGracefully() {
    shutdown();
    boolean forceStop;
    long remainingNanos = TimeUnit.MILLISECONDS.toNanos(SHUTDOWN_DRAIN_MILLIS);
    lock.lock();
    try {
      while ((activeCount > 0 || !queue.isEmpty()) && remainingNanos > 0L) {
        remainingNanos = terminated.awaitNanos(remainingNanos);
      }
      forceStop = activeCount > 0 || !queue.isEmpty();
    } catch (InterruptedException e) {
      forceStop = true;
      Thread.currentThread().interrupt();
    } finally {
      lock.unlock();
    }
    if (forceStop) {
      shutdownNow();
    }
  }

  @Override
  public int getSubmittedTasksCount() {
    lock.lock();
    try {
      return submittedTasksCount;
    } finally {
      lock.unlock();
    }
  }

  @Override
  public int getMaxSubmittedTaskCount() {
    return maxSubmittedTaskCount;
  }

  /**
   * Starts a fresh thread for {@code initial}, iterating without recursion if a launch fails while
   * queued tasks remain.
   */
  private void startWorker(Runnable initial, boolean propagateFirstFailure) {
    Runnable current = initial;
    boolean firstAttempt = true;
    while (current != null) {
      Thread thread;
      try {
        Runnable taskToRun = current;
        thread = threadFactory.newThread(() -> runTask(taskToRun));
      } catch (RuntimeException | Error failure) {
        Runnable next = releaseSlot(null);
        if (firstAttempt && propagateFirstFailure) {
          reportIfNotNull(next, failure);
          throw failure;
        }
        TaskErrors.report(errorListener, "BoundedVirtualExecutor thread creation failed", failure);
        current = next;
        firstAttempt = false;
        continue;
      }
      lock.lock();
      try {
        activeThreads.add(thread);
      } finally {
        lock.unlock();
      }
      try {
        thread.start();
      } catch (RuntimeException | Error failure) {
        Runnable next = releaseSlot(thread);
        if (firstAttempt && propagateFirstFailure) {
          reportIfNotNull(next, failure);
          throw failure;
        }
        TaskErrors.report(errorListener, "BoundedVirtualExecutor thread start failed", failure);
        current = next;
        firstAttempt = false;
        continue;
      }
      // Re-check forceStopped after start() because interrupting a NEW thread is a no-op.
      if (forceStopped) {
        thread.interrupt();
      }
      return;
    }
  }

  private void reportIfNotNull(@Nullable Runnable next, Throwable firstFailure) {
    if (next != null) {
      TaskErrors.report(errorListener, "BoundedVirtualExecutor queued launch pending after failure", firstFailure);
      startWorker(next, false);
    }
  }

  private void runTask(Runnable task) {
    Throwable failure = null;
    try {
      task.run();
    } catch (Throwable t) {
      failure = t;
    }
    if (failure != null) {
      TaskErrors.report(errorListener, "BoundedVirtualExecutor task failed", failure);
    }
    Runnable next = releaseSlot(Thread.currentThread());
    if (next != null) {
      startWorker(next, false);
    }
  }

  private @Nullable Runnable releaseSlot(@Nullable Thread thread) {
    lock.lock();
    try {
      if (thread != null) {
        activeThreads.remove(thread);
      }
      activeCount--;
      submittedTasksCount--;
      Runnable next = queue.pollFirst();
      if (next != null) {
        activeCount++;
        return next;
      }
      if (activeCount == 0) {
        terminated.signalAll();
      }
      return null;
    } finally {
      lock.unlock();
    }
  }
}
