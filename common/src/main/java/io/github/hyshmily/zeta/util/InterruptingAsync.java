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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import java.util.concurrent.*;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * Asynchronous supplier execution whose timeout and cancellation <b>interrupt</b> the executing
 * worker thread, preventing slow or wedged tasks from silently shrinking the pool.
 *
 * <p><b>Interrupt isolation.</b> Each invocation allocates a single {@link InterruptingTask}
 * serving as future and {@link Runnable}, with one private monitor guarding its phase transitions.
 * Timeout and cancellation interrupt the worker thread only while holding that monitor with the
 * task still active, and task exit clears both the thread reference and any residual interrupt flag
 * so reused pool threads never observe a stray interrupt.
 *
 * <p><b>Execution-only timeout.</b> The timeout starts when the executor begins running the task,
 * not at submission time, so queue wait under backlog does not consume execution budget.
 *
 * <p><b>The timeout never runs dependent code on the timer thread.</b> {@code orTimeout} fires on
 * the JDK's single, JVM-global delayer thread, and completing a future there runs every attached
 * {@code whenComplete}/{@code whenCompleteAsync}-less callback inline — a cache bin lock, a circuit
 * breaker update, a log write, a scheduler re-arm or an arbitrary caller callback. One slow callback
 * there freezes every timeout in the process (design decisions: load protection). When a completion
 * executor is supplied, the timeout interrupts the worker inline (that part must be prompt) and
 * hands the terminal publication to that executor, so dependents run on a pool thread. A normal
 * completion still publishes on the worker thread: the hot path keeps its thread locality, and only
 * the timer path pays the hand-off.
 *
 * <p><b>Executor contract.</b> Pass an executor dedicated to tasks whose interrupt flag is owned
 * exclusively by this timeout machinery. Exception propagation matches
 * {@link CompletableFuture#supplyAsync}; executor saturation throws
 * {@link RejectedExecutionException} synchronously.
 *
 * <p>Thread-safe.
 */
@Internal
public final class InterruptingAsync {

  /** Prevents instantiation of this utility class. */
  private InterruptingAsync() {
    throw new AssertionError("No InterruptingAsync instances");
  }

  /**
   * Executes {@code supplier} asynchronously on {@code executor}, completing exceptionally with
   * {@link TimeoutException} and interrupting the executing thread if execution exceeds
   * {@code timeout}. Queue wait prior to task start is excluded from the budget. The terminal
   * outcome of a timeout is published on the timer thread, so every dependent runs there.
   *
   * @param supplier the task to execute asynchronously
   * @param executor the executor running the task (must dedicate interrupt ownership to this helper)
   * @param timeout  maximum execution duration; must be strictly positive
   * @param unit     time unit for {@code timeout}
   * @param <T>      the result type
   * @return a future completing with the supplier's result, {@link TimeoutException},
   *         {@link CancellationException}, or the supplier's failure
   * @throws IllegalArgumentException   if {@code timeout <= 0}
   * @throws RejectedExecutionException if {@code executor} rejects the task
   */
  public static <T> CompletableFuture<T> supplyAsync(
    Supplier<? extends T> supplier,
    Executor executor,
    long timeout,
    TimeUnit unit
  ) {
    return supplyAsync(supplier, executor, timeout, unit, null);
  }

  /**
   * Executes {@code supplier} asynchronously on {@code executor} under the same contract as
   * {@link #supplyAsync(Supplier, Executor, long, TimeUnit)}, but publishes a timeout on
   * {@code completionExecutor} instead of on the shared timer thread.
   *
   * @param supplier           the task to execute asynchronously
   * @param executor           the executor running the task (must dedicate interrupt ownership)
   * @param timeout            maximum execution duration; must be strictly positive
   * @param unit               time unit for {@code timeout}
   * @param completionExecutor where a timed-out task publishes its terminal outcome, or {@code null}
   *                           to publish on the timer thread; must not run the task itself
   * @param <T>                the result type
   * @return a future completing with the supplier's result, {@link TimeoutException},
   *         {@link CancellationException}, or the supplier's failure
   * @throws IllegalArgumentException   if {@code timeout <= 0}
   * @throws RejectedExecutionException if {@code executor} rejects the task
   */
  public static <T> CompletableFuture<T> supplyAsync(
    Supplier<? extends T> supplier,
    Executor executor,
    long timeout,
    TimeUnit unit,
    @Nullable Executor completionExecutor
  ) {
    if (timeout <= 0L) {
      throw new IllegalArgumentException("timeout must be > 0, got " + timeout);
    }
    InterruptingTask<T> task = new InterruptingTask<>(timeout, unit, supplier, completionExecutor);
    executor.execute(task);
    return task;
  }

  /**
   * Single per-invocation allocation combining {@link CompletableFuture} and {@link Runnable}, plus
   * the private monitor guarding its interrupt phase.
   *
   * <p>The monitor is a private object rather than the task instance: the task is handed out as a
   * {@link CompletableFuture}, and a caller that happens to hold the instance monitor would
   * otherwise block the timeout path from delivering its interrupt.
   *
   * <p>Mutually exclusive {@link #state} phases under {@link #lock}:
   * {@code Supplier} (queued) -&gt; {@code Thread} (running) -&gt; {@code ABORTED} (terminal timeout
   * or cancellation) or {@code null} (exited normally).
   */
  private static final class InterruptingTask<T> extends CompletableFuture<T> implements Runnable {

    /**
     * Sentinel written before timeout/cancellation completes the future so a finishing worker
     * recognizes it lost ownership and does not race to publish a loaded result.
     */
    private static final Object ABORTED = new Object();

    /** Where a timed-out task publishes its outcome, or {@code null} to publish on the timer thread. */
    private final @Nullable Executor completionExecutor;

    /** Guards every {@link #state} transition; never exposed to callers. */
    private final Object lock = new Object();

    private final long timeoutNanos;

    @GuardedBy("lock")
    private @Nullable Object state;

    /** Creates a queued task capturing {@code supplier} and its execution budget in nanoseconds. */
    private InterruptingTask(
      long timeout,
      TimeUnit unit,
      Supplier<? extends T> supplier,
      @Nullable Executor completionExecutor
    ) {
      this.state = supplier;
      this.timeoutNanos = unit.toNanos(timeout);
      this.completionExecutor = completionExecutor;
    }

    /**
     * Transitions from queued to running, arms the execution timeout, runs the supplier, leaves
     * the interruptible phase cleanly, and publishes the outcome unless already aborted.
     */
    @Override
    @SuppressWarnings({ "unchecked", "java:S1181" })
    public void run() {
      Supplier<? extends T> supplier;
      synchronized (lock) {
        // Guard against cancellation that landed while queued so the supplier never runs.
        if (!(state instanceof Supplier<?> queued) || isDone()) {
          if (state != ABORTED) {
            state = null;
          }
          return;
        }
        supplier = (Supplier<? extends T>) queued;
        state = Thread.currentThread();
      }

      T result = null;
      boolean aborted;
      Throwable failure = null;
      try {
        // Arm timeout on execution start so queue wait does not eat into the execution budget.
        orTimeout(timeoutNanos, TimeUnit.NANOSECONDS);
        result = supplier.get();
      } catch (Throwable t) {
        failure = t;
      } finally {
        synchronized (lock) {
          // Leave the interruptible phase and clear any stale interrupt before publishing:
          // complete*() runs dependent callbacks inline on this thread.
          aborted = state == ABORTED;
          if (!aborted) {
            state = null;
          }
          boolean ignored = Thread.interrupted();
        }
      }

      if (aborted) {
        // Timeout or cancellation already interrupted this thread and owns the terminal outcome.
        return;
      }
      if (failure == null) {
        complete(result);
      } else {
        // Mirror CompletableFuture.supplyAsync: keep CompletionException as-is, wrap others once.
        completeExceptionally(failure instanceof CompletionException ? failure : new CompletionException(failure));
      }
    }

    /**
     * Interrupts the running worker thread and, when a completion executor is configured, publishes
     * the timeout there so no dependent runs on the shared timer thread.
     *
     * <p>The interrupt stays synchronous — it is what releases the pool thread and what makes the
     * wedged supplier stop — while the publication is the part that runs caller code. A rejected
     * publication falls back to the timer thread rather than losing the timeout: a future nobody
     * completes would hang every waiter.
     */
    @Override
    public boolean completeExceptionally(Throwable cause) {
      if (cause instanceof TimeoutException && !isDone()) {
        if (!interruptRunning()) {
          return false;
        }
        Executor offload = completionExecutor;
        if (offload != null) {
          try {
            offload.execute(() -> super.completeExceptionally(cause));
            return true;
          } catch (RejectedExecutionException e) {
            // The settlement pool is gone (shutdown): publish here instead of stranding the future.
          }
        }
      }
      return super.completeExceptionally(cause);
    }

    /**
     * Cancels the future and interrupts the running worker thread (even when
     * {@code mayInterruptIfRunning} is {@code false}) so external cancellation releases the pool
     * thread promptly.
     */
    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
      if (!isDone()) {
        interruptRunning();
      }
      return super.cancel(mayInterruptIfRunning);
    }

    /**
     * Marks the task aborted and interrupts the executing thread once if still inside {@link #run()}.
     *
     * @return {@code true} if this call transitioned the task to {@link #ABORTED}, {@code false} if
     *         already aborted
     */
    private boolean interruptRunning() {
      synchronized (lock) {
        Object phase = state;
        if (phase == ABORTED) {
          return false;
        }
        state = ABORTED;
        if (phase instanceof Thread running) {
          running.interrupt();
        }
        return true;
      }
    }
  }
}
