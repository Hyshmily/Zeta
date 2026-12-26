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

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.PriorityQueue;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.Delayed;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import org.jspecify.annotations.Nullable;

/**
 * Deterministic {@link ScheduledExecutorService} driven by an explicit virtual clock.
 *
 * <p>Tasks never run on background threads; callers advance time with {@link #advance(Duration)}
 * or {@link #advanceMillis(long)}, drain currently due work with {@link #runDue()}, or flush every
 * queued task once with {@link #runAllPending()}.
 */
public final class ManualScheduledExecutor extends AbstractExecutorService implements ScheduledExecutorService {

  private final AtomicLong seq = new AtomicLong();
  private final List<Long> recordedDelaysMillis = new ArrayList<>();
  private final PriorityQueue<Task<?>> queue = new PriorityQueue<>();
  private long nowNanos;
  private boolean shutdown;
  private boolean rejectAll;

  /** Returns the current virtual clock reading in nanoseconds. */
  public synchronized long nowNanos() {
    return nowNanos;
  }

  /** Returns the number of queued, uncancelled tasks awaiting execution. */
  public synchronized int pendingCount() {
    purgeCancelled();
    return queue.size();
  }

  /** Advances virtual time by {@code duration} and executes all tasks due at or before the new time. */
  public int advance(Duration duration) {
    return advanceNanos(duration.toNanos());
  }

  /** Advances virtual time by {@code millis} and executes all tasks due at or before the new time. */
  public int advanceMillis(long millis) {
    return advanceNanos(TimeUnit.MILLISECONDS.toNanos(millis));
  }

  /** Returns the delays (in milliseconds) requested by every scheduled task in submission order. */
  public synchronized List<Long> recordedDelaysMillis() {
    return List.copyOf(recordedDelaysMillis);
  }

  /** Enables or disables rejecting all subsequent submissions with {@link RejectedExecutionException}. */
  public synchronized ManualScheduledExecutor rejectAll(boolean rejectAll) {
    this.rejectAll = rejectAll;
    return this;
  }

  /** Runs the single earliest queued task regardless of deadline, advancing virtual time to it. */
  public boolean runNext() {
    Task<?> next;
    synchronized (this) {
      purgeCancelled();
      next = queue.poll();
      if (next == null) {
        return false;
      }
      if (next.dueNanos > nowNanos) {
        nowNanos = next.dueNanos;
      }
    }
    runTask(next);
    return true;
  }

  /** Runs every uncancelled task whose scheduled deadline is {@code <= nowNanos()}. */
  public int runDue() {
    int ran = 0;
    for (;;) {
      Task<?> next;
      synchronized (this) {
        purgeCancelled();
        next = queue.peek();
        if (next == null || next.dueNanos > nowNanos) {
          return ran;
        }
        queue.poll();
      }
      runTask(next);
      ran++;
    }
  }

  /** Runs every currently queued task once, in deadline then FIFO order, advancing to each deadline. */
  public int runAllPending() {
    long cutoff = seq.get();
    int ran = 0;
    for (;;) {
      Task<?> next;
      synchronized (this) {
        purgeCancelled();
        next = queue.peek();
        if (next == null || next.order >= cutoff) {
          return ran;
        }
        queue.poll();
        if (next.dueNanos > nowNanos) {
          nowNanos = next.dueNanos;
        }
      }
      runTask(next);
      ran++;
    }
  }

  @Override
  public void execute(Runnable command) {
    enqueueVoid(command);
  }

  @Override
  public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
    return enqueue(
      () -> {
        command.run();
        return null;
      },
      delay,
      0L,
      false,
      unit
    );
  }

  @Override
  public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit) {
    return enqueue(callable, delay, 0L, false, unit);
  }

  @Override
  public ScheduledFuture<?> scheduleAtFixedRate(Runnable command, long initialDelay, long period, TimeUnit unit) {
    if (period <= 0L) {
      throw new IllegalArgumentException("period must be > 0");
    }
    return enqueue(
      () -> {
        command.run();
        return null;
      },
      initialDelay,
      unit.toNanos(period),
      true,
      unit
    );
  }

  @Override
  public ScheduledFuture<?> scheduleWithFixedDelay(Runnable command, long initialDelay, long delay, TimeUnit unit) {
    if (delay <= 0L) {
      throw new IllegalArgumentException("delay must be > 0");
    }
    return enqueue(
      () -> {
        command.run();
        return null;
      },
      initialDelay,
      unit.toNanos(delay),
      false,
      unit
    );
  }

  @Override
  public synchronized void shutdown() {
    shutdown = true;
  }

  @Override
  public synchronized List<Runnable> shutdownNow() {
    shutdown = true;
    if (queue.isEmpty()) {
      return Collections.emptyList();
    }
    List<Runnable> remaining = new ArrayList<>(queue.size());
    Task<?> task;
    while ((task = queue.poll()) != null) {
      if (!task.cancelled) {
        remaining.add(task::runDiscard);
      }
    }
    return remaining;
  }

  @Override
  public synchronized boolean isShutdown() {
    return shutdown;
  }

  @Override
  public synchronized boolean isTerminated() {
    purgeCancelled();
    return shutdown && queue.isEmpty();
  }

  @Override
  public boolean awaitTermination(long timeout, TimeUnit unit) {
    return isTerminated();
  }

  private int advanceNanos(long deltaNanos) {
    if (deltaNanos < 0L) {
      throw new IllegalArgumentException("advance duration must be >= 0");
    }
    synchronized (this) {
      nowNanos += deltaNanos;
    }
    return runDue();
  }

  private void enqueueVoid(Runnable command) {
    synchronized (this) {
      if (shutdown || rejectAll) {
        throw new RejectedExecutionException("ManualScheduledExecutor rejected task");
      }
      recordedDelaysMillis.add(0L);
      queue.add(
        new Task<>(
          () -> {
            command.run();
            return null;
          },
          nowNanos,
          0L,
          false,
          seq.getAndIncrement()
        )
      );
    }
  }

  private <V> ScheduledFuture<V> enqueue(
    Callable<V> callable,
    long delay,
    long periodNanos,
    boolean fixedRate,
    TimeUnit unit
  ) {
    long delayNanos = Math.max(0L, unit.toNanos(delay));
    synchronized (this) {
      if (shutdown || rejectAll) {
        throw new RejectedExecutionException("ManualScheduledExecutor rejected task");
      }
      recordedDelaysMillis.add(TimeUnit.NANOSECONDS.toMillis(delayNanos));
      Task<V> task = new Task<>(callable, nowNanos + delayNanos, periodNanos, fixedRate, seq.getAndIncrement());
      queue.add(task);
      return task;
    }
  }

  private void runTask(Task<?> task) {
    if (!task.execute()) {
      return;
    }
    synchronized (this) {
      if (shutdown || task.cancelled) {
        return;
      }
      long nextDue = task.fixedRate ? task.dueNanos + task.periodNanos : nowNanos + task.periodNanos;
      task.dueNanos = nextDue;
      task.order = seq.getAndIncrement();
      queue.add(task);
    }
  }

  private synchronized void purgeCancelled() {
    queue.removeIf(task -> task.cancelled);
  }

  private final class Task<V> implements ScheduledFuture<V> {

    private final Callable<V> callable;
    private final long periodNanos;
    private final boolean fixedRate;
    private long dueNanos;
    private long order;
    private boolean done;
    private boolean cancelled;
    private @Nullable V result;
    private @Nullable Throwable failure;

    private Task(Callable<V> callable, long dueNanos, long periodNanos, boolean fixedRate, long order) {
      this.callable = callable;
      this.dueNanos = dueNanos;
      this.periodNanos = periodNanos;
      this.fixedRate = fixedRate;
      this.order = order;
    }

    private boolean isPeriodic() {
      return periodNanos > 0L;
    }

    private void runDiscard() {
      execute();
    }

    private boolean execute() {
      synchronized (ManualScheduledExecutor.this) {
        if (cancelled) {
          return false;
        }
      }
      try {
        V value = callable.call();
        synchronized (ManualScheduledExecutor.this) {
          if (!isPeriodic() && !cancelled) {
            result = value;
            done = true;
          }
          return isPeriodic() && !cancelled;
        }
      } catch (Throwable error) {
        synchronized (ManualScheduledExecutor.this) {
          if (!cancelled) {
            failure = error;
            done = true;
          }
          return false;
        }
      }
    }

    @Override
    public long getDelay(TimeUnit unit) {
      long remaining;
      synchronized (ManualScheduledExecutor.this) {
        remaining = dueNanos - nowNanos;
      }
      return unit.convert(remaining, TimeUnit.NANOSECONDS);
    }

    @Override
    public int compareTo(Delayed other) {
      if (other instanceof Task<?> task) {
        int byDue = Long.compare(dueNanos, task.dueNanos);
        return byDue != 0 ? byDue : Long.compare(order, task.order);
      }
      return Long.compare(getDelay(TimeUnit.NANOSECONDS), other.getDelay(TimeUnit.NANOSECONDS));
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
      synchronized (ManualScheduledExecutor.this) {
        if (done || cancelled) {
          return false;
        }
        cancelled = true;
        done = true;
        queue.remove(this);
        return true;
      }
    }

    @Override
    public boolean isCancelled() {
      synchronized (ManualScheduledExecutor.this) {
        return cancelled;
      }
    }

    @Override
    public boolean isDone() {
      synchronized (ManualScheduledExecutor.this) {
        return done || cancelled;
      }
    }

    @Override
    public @Nullable V get() throws ExecutionException {
      synchronized (ManualScheduledExecutor.this) {
        if (cancelled) {
          throw new CancellationException();
        }
        if (failure != null) {
          throw new ExecutionException(failure);
        }
        if (!done) {
          throw new IllegalStateException("Task has not run yet; call advance/runDue/runAllPending first");
        }
        return result;
      }
    }

    @Override
    public @Nullable V get(long timeout, TimeUnit unit) throws ExecutionException, TimeoutException {
      synchronized (ManualScheduledExecutor.this) {
        if (cancelled) {
          throw new CancellationException();
        }
        if (failure != null) {
          throw new ExecutionException(failure);
        }
        if (!done) {
          throw new TimeoutException("Task has not run yet");
        }
        return result;
      }
    }
  }
}
