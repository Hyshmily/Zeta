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

import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.util.Internal;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.function.LongSupplier;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * A {@link ScheduledThreadPoolExecutor} whose periodic tasks are exception-safe and never overlap.
 *
 * <p><b>Deviations from JDK semantics:</b>
 * <ul>
 *   <li><b>Non-overlapping cadence.</b> Both {@link #scheduleAtFixedRate(Runnable, long, long, TimeUnit)}
 *       and {@link #scheduleWithFixedDelay(Runnable, long, long, TimeUnit)} schedule the next run
 *       <em>after</em> the current run completes, so a single task is never executed by two
 *       threads at the same time.</li>
 *   <li><b>Phase-anchored fixed rate.</b> {@code scheduleAtFixedRate} keeps the cadence anchored
 *       to the original phase instead of backsliding: after each run the next slot advances by
 *       exactly one {@code period} from the previous slot. If a run overshoots its slot, the
 *       missed ticks are <em>skipped</em> and the cadence lands on the next slot of the original
 *       grid (no back-to-back catch-up bursts, no cumulative drift). This matches the design of
 *       Threadly's {@code RecurringRateTaskWrapper} (cadence anchored to the schedule, never
 *       degraded to {@code period + execution time}) while deliberately avoiding its
 *       back-to-back catch-up behaviour, which would burst heartbeat and window-sliding tasks
 *       after a slow run.</li>
 *   <li><b>Exception tolerance.</b> If a task throws {@link Throwable}, the exception is routed
 *       through the injected {@link ZetaErrorListener} (WARN log when absent) and
 *       the periodic chain continues. The JDK permanently cancels a periodic task after the
 *       first uncaught exception, which would silently kill cluster heartbeats, window sliding,
 *       and buffer flushes.</li>
 *   <li><b>Cancellable periodic chains.</b> {@link #remove(Runnable)} unregisters a periodic
 *       chain started with {@code scheduleAtFixedRate} / {@code scheduleWithFixedDelay} by the
 *       original {@code command}, preventing all future runs. The JDK's {@code remove} cannot
 *       find the command because the executor only knows the internal chain wrapper.</li>
 *   <li><b>Terminal {@code isDone()} and blocking {@code get()}.</b> The returned future reports
 *       {@code isDone() == true} only when the chain has stopped for good — cancelled, or ended by
 *       executor shutdown — never merely because the current link finished, which would flicker
 *       between the links of a healthy chain. {@code get()} waits for that terminal state: a
 *       healthy chain has no per-run result, so it blocks until cancellation or shutdown, like the
 *       JDK's periodic future.</li>
 * </ul>
 *
 * <p>One-shot scheduling via {@link #schedule(Runnable, long, TimeUnit)} (and the callable
 * variant) is inherited unchanged from the JDK.
 *
 * <p>The returned {@link ScheduledFuture} tracks the chain: {@link ScheduledFuture#cancel(boolean)} stops all
 * future runs and optionally interrupts the currently executing run — it returns {@code true}
 * once the chain is stopped, regardless of whether the link that happened to be executing at
 * that moment could be interrupted. {@code isDone()} and {@code get()} both report the chain's
 * terminal state (cancelled or ended by shutdown); a healthy chain blocks in {@code get()}.
 */
@Internal
public class PeriodicScheduler extends ScheduledThreadPoolExecutor {

  /** Chain lifecycle codes; {@link #CANCELLED_BIT} is set by both cancelled states. */
  private static final int ACTIVE = 0;
  private static final int TERMINATED = 1;
  private static final int CANCELLED_NO_INTERRUPT = 2;
  private static final int CANCELLED_INTERRUPT = 3;
  private static final int CANCELLED_BIT = 2;

  /** CAS handle for {@link PeriodicChain#state}. */
  private static final VarHandle PERIODIC_STATE;

  static {
    try {
      PERIODIC_STATE = MethodHandles.privateLookupIn(PeriodicChain.class, MethodHandles.lookup()).findVarHandle(
        PeriodicChain.class,
        "state",
        int.class
      );
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  /**
   * Registry of periodic chains keyed by the original {@code command}. Used by
   * {@link #remove(Runnable)}: the JDK's {@code DelayedWorkQueue} only knows the internal chain
   * wrapper, so removal has to go through this registry. Entries are removed when a chain ends
   * (cancellation, shutdown, or replacement by a re-registered command).
   */
  private final ConcurrentHashMap<Runnable, PeriodicChain> chains = new ConcurrentHashMap<>();
  private final @Nullable ZetaErrorListener errorListener;
  private final LongSupplier nanoSource;

  /**
   * Set before the registry sweep in {@link #shutdown()} and {@link #shutdownNow()}. A
   * registration racing shutdown checks it in {@code scheduleLink}, so a chain cannot queue a
   * link the sweep already missed.
   */
  private volatile boolean closing;

  /**
   * Creates a safe scheduled executor with the given core pool size and thread factory.
   *
   * @param corePoolSize  the number of threads to keep in the pool
   * @param threadFactory the factory used when creating new threads
   */
  public PeriodicScheduler(int corePoolSize, ThreadFactory threadFactory) {
    this(corePoolSize, threadFactory, System::nanoTime, null);
  }

  /**
   * Creates a safe scheduled executor driven by {@code nanoSource} for its monotonic clock.
   *
   * @param corePoolSize  the number of threads to keep in the pool
   * @param threadFactory the factory used when creating new threads
   * @param nanoSource    the monotonic nanosecond clock source
   */
  public PeriodicScheduler(int corePoolSize, ThreadFactory threadFactory, LongSupplier nanoSource) {
    this(corePoolSize, threadFactory, nanoSource, null);
  }

  /**
   * Creates a safe scheduled executor reporting periodic task failures to {@code errorListener}.
   */
  public PeriodicScheduler(int corePoolSize, ThreadFactory threadFactory, @Nullable ZetaErrorListener errorListener) {
    this(corePoolSize, threadFactory, System::nanoTime, errorListener);
  }

  /**
   * Creates a safe scheduled executor driven by {@code nanoSource} and reporting periodic task
   * failures to {@code errorListener}.
   *
   * @param corePoolSize  the number of threads to keep in the pool
   * @param threadFactory the factory used when creating new threads
   * @param nanoSource    the monotonic nanosecond clock source
   * @param errorListener optional failure listener; {@code null} falls back to logging
   */
  public PeriodicScheduler(
    int corePoolSize,
    ThreadFactory threadFactory,
    LongSupplier nanoSource,
    @Nullable ZetaErrorListener errorListener
  ) {
    super(corePoolSize, threadFactory);
    this.nanoSource = Objects.requireNonNull(nanoSource, "nanoSource");
    this.errorListener = errorListener;
    // Cancelled chain links must leave the delay queue immediately. Without this the JDK keeps
    // the cancelled ScheduledFutureTask — and every object the link closes over — queued for its
    // full delay, and a link cancelled concurrently with shutdown() keeps the pool from reaching
    // TERMINATED until that delay expires.
    setRemoveOnCancelPolicy(true);
  }

  /**
   * Publishes a periodic chain's next link before the executor makes it visible to a worker.
   *
   * <p>{@link ScheduledThreadPoolExecutor#schedule} calls this hook before
   * {@code delayedExecute}, so the chain's {@code current} reference is already the queued link
   * when a worker can take it. A link that runs immediately and schedules its successor therefore
   * cannot be overwritten by the scheduling thread's post-{@code schedule} assignment.
   *
   * @param runnable the caller's command
   * @param task     the executor's scheduled wrapper
   * @param <V>      the future's result type
   * @return {@code task}, unchanged
   */
  @Override
  protected <V> RunnableScheduledFuture<V> decorateTask(Runnable runnable, RunnableScheduledFuture<V> task) {
    if (runnable instanceof PeriodicChain periodic) {
      periodic.current = task;
    }
    return task;
  }

  @Override
  @NonNull
  public ScheduledFuture<?> scheduleAtFixedRate(
    @NonNull Runnable command,
    long initialDelay,
    long period,
    @NonNull TimeUnit unit
  ) {
    return startPeriodic(command, initialDelay, period, unit, true, "period");
  }

  @Override
  @NonNull
  public ScheduledFuture<?> scheduleWithFixedDelay(
    @NonNull Runnable command,
    long initialDelay,
    long delay,
    @NonNull TimeUnit unit
  ) {
    return startPeriodic(command, initialDelay, delay, unit, false, "delay");
  }

  private ScheduledFuture<?> startPeriodic(
    Runnable command,
    long initialDelay,
    long interval,
    TimeUnit unit,
    boolean fixedRate,
    String intervalName
  ) {
    // Matches JDK validation. A non-positive interval would otherwise produce a busy
    // self-rescheduling loop inside the chain.
    if (interval <= 0) {
      throw new IllegalArgumentException(intervalName + " must be greater than zero");
    }
    if (closing || isShutdown()) {
      // A chain created after shutdown has no one to run it; the JDK contract is to refuse it here
      // rather than hand back a future that is already done.
      throw new RejectedExecutionException("PeriodicScheduler is shut down");
    }
    // Positive = phase-anchored rate; negative = completion-relative delay.
    long gapNanos = unit.toNanos(interval);
    return new PeriodicChain(command, fixedRate ? gapNanos : -gapNanos).start(initialDelay, unit);
  }

  /**
   * Removes a periodic chain started by the original {@code command}, in addition to
   * the JDK's one-shot task removal.
   *
   * <p>The JDK's queue only knows the internal chain wrapper, so it cannot match the
   * command the caller scheduled. The registry resolves the chain and cancels it: no
   * later link runs, and the chain's future reports done.
   *
   * @param task the original command, or {@code null}
   * @return {@code true} when a queued one-shot task or a registered chain was removed
   */
  @Override
  public boolean remove(Runnable task) {
    if (task != null) {
      PeriodicChain chain = chains.remove(task);
      if (chain != null) {
        return chain.cancel(false);
      }
    }
    return super.remove(task);
  }

  /**
   * Initiates an orderly shutdown and terminates every registered periodic
   * chain.
   *
   * <p>A chain waits for its next run as an ordinary <em>one-shot delayed</em>
   * task, so the JDK's shutdown policy ({@code
   * executeExistingDelayedTasksAfterShutdown = true}, {@code
   * continueExistingPeriodicTasksAfterShutdown = false}) would keep it queued
   * for a full period and then run the command one last time. That contradicts
   * the class contract: a periodic chain ends at shutdown, and its future
   * reports {@code isDone() == true} from then on. Terminating the chains
   * explicitly also clears the registry, so neither the chain object nor the
   * task it closes over is retained by a drained queue.
   *
   * <p>A run already in progress is allowed to finish (JDK {@code shutdown}
   * semantics); only the next link is cancelled.
   *
   * <p>{@link #closing} is set before the registry sweep, so a chain registering
   * concurrently either lands in the sweep or sees the flag in {@code scheduleLink};
   * neither path can queue a link that outlives the shutdown.
   */
  @Override
  public void shutdown() {
    closing = true;
    terminateChains();
    super.shutdown();
  }

  /**
   * Initiates an immediate shutdown, terminating every registered periodic
   * chain and returning the tasks that never commenced execution.
   *
   * @return the queued tasks that were drained without running
   */
  @Override
  @NonNull
  public List<Runnable> shutdownNow() {
    // The flag and the drain run first: super.shutdownNow() interrupts running links, and a link
    // that reschedules after the drain would leave its next run queued in a dead executor. The
    // chains are terminated after the drain, so a link interrupted by the stop cannot register a
    // successor behind it.
    closing = true;
    List<Runnable> drained = super.shutdownNow();
    terminateChains();
    return drained;
  }

  /**
   * Ends every registered periodic chain: marks it terminal, cancels its
   * queued next link (a running link is not interrupted) and drops it from the
   * registry.
   */
  private void terminateChains() {
    for (PeriodicChain chain : chains.values()) {
      chain.terminate();
    }
    chains.clear();
  }

  /**
   * A single-run link of a periodic chain. Each run reschedules the next link after completing,
   * so the chain is exception-tolerant and never executes concurrently. The task is only ever
   * executed by this executor's threads, one link at a time.
   *
   * <p>Two scheduling modes, encoded in the sign of {@link #gapNanos}:
   * <ul>
   *   <li><b>Fixed delay</b> ({@code gapNanos < 0}): the gap between the end of one run and
   *       the start of the next is {@code -gapNanos}.</li>
   *   <li><b>Phase-anchored rate</b> ({@code gapNanos > 0}): {@code nextRunTimeNanos} starts
   *       at {@code now + initialDelay} and advances by exactly one {@code period} per run, so
   *       the cadence never drifts. If the run overshoots the slot, the missed ticks are skipped
   *       and the cadence lands on the next slot of the original grid instead of firing
   *       back-to-back.</li>
   * </ul>
   */
  // Suppressing java:S3077/S3078: the volatile `current` reference is only ever REASSIGNED
  // (the ScheduledFuture object itself is thread-safe by JDK contract — we never mutate its
  // internals), and `nextRunTimeNanos` is read/written exclusively along the chain's serialized
  // execution path where the schedule() submission establishes the happens-before edge.
  @SuppressWarnings({ "java:S3077", "java:S3078" })
  final class PeriodicChain implements ScheduledFuture<Void>, Runnable {

    /** Positive = phase-anchored rate; negative = completion-relative delay. */
    private final long gapNanos;
    private final Runnable command;
    /**
     * Released once the chain reaches a terminal state. {@link #get()} waits on it, so
     * {@code get()} and {@link #isDone()} report the same condition.
     */
    private final CountDownLatch terminal = new CountDownLatch(1);

    /**
     * The newest link. {@link PeriodicScheduler#decorateTask} installs it before the
     * executor enqueues the wrapper, and the scheduling thread never assigns it after
     * {@code schedule()} returns; a fast run that schedules its successor therefore cannot be
     * overwritten by the previous link's scheduler.
     */
    private volatile @Nullable ScheduledFuture<?> current;

    /**
     * Absolute slot of the next run, in {@link #nanoSource} scale. Only meaningful in rate
     * mode. It is read and written exclusively along the chain's own serialized execution path
     * (the {@code schedule()} submission establishes a happens-before edge between links), so a
     * plain field is safe.
     */
    private long nextRunTimeNanos;

    /**
     * Lifecycle code: {@link #ACTIVE}, {@link #TERMINATED},
     * {@link #CANCELLED_NO_INTERRUPT} or {@link #CANCELLED_INTERRUPT}. Accessed
     * through {@link #PERIODIC_STATE} so the compound cancel transition is one CAS
     * and every read is volatile. A terminal code distinguishes shutdown from
     * cancellation and keeps the caller's interrupt request for the compensating
     * cancel in {@link #scheduleLink}.
     */
    @SuppressWarnings("unused")
    private int state;

    private PeriodicChain(Runnable command, long gapNanos) {
      this.command = command;
      this.gapNanos = gapNanos;
      // Registration happens before start() by design (the double-registration
      // guard below needs the registry slot). A remove() landing in this
      // window cancels the chain, and start()'s scheduleLink then sees
      // cancelled and submits nothing. The one racy interleave — cancel
      // between the scheduleLink check and the schedule submission — submits
      // a single link that observes cancelled at run() entry and stops there,
      // so no run ever escapes a cancellation that preceded it.
      PeriodicChain previous = chains.put(command, this);
      if (previous != null) {
        // The same command was registered twice: the previous chain must stop, otherwise both
        // chains would keep rescheduling the same command indefinitely.
        previous.cancel(false);
      }
    }

    private ScheduledFuture<Void> start(long initialDelay, TimeUnit unit) {
      // The JDK treats a negative initial delay as "run now"; matching that here keeps the
      // phase anchor from landing in the past and skewing every later slot.
      long initialDelayNanos = Math.max(0L, unit.toNanos(initialDelay));
      if (gapNanos > 0L) {
        // Anchor the cadence phase: the first slot is now + initialDelay, and every subsequent
        // slot advances by exactly one period from here (see scheduleNext()).
        nextRunTimeNanos = nanoSource.getAsLong() + initialDelayNanos;
      }
      scheduleLink(initialDelayNanos, true);
      return this;
    }

    private int stateCode() {
      return (int) PERIODIC_STATE.getVolatile(this);
    }

    @Override
    @SuppressWarnings("java:S1181")
    // catching Throwable is deliberate: an Error must not kill the cadence of
    // heartbeats/window-slides/flushes, and the chain link must never leak an exception into the worker loop
    public void run() {
      if (stateCode() != ACTIVE) {
        return;
      }
      boolean fatal = false;
      try {
        command.run();
      } catch (VirtualMachineError e) {
        // A chain that reschedules after an OutOfMemoryError looks alive while every run fails:
        // the process keeps a heartbeat cadence it can no longer serve. Terminate this chain and
        // let the error reach the uncaught-exception handler instead.
        fatal = true;
        terminate();
        throw e;
      } catch (Throwable t) {
        // Exception tolerance: report the throwable and keep the chain alive.
        TaskErrors.report(errorListener, "PeriodicScheduler task threw; the next run is still scheduled", t);
      } finally {
        if (!fatal) {
          scheduleNext();
        }
      }
    }

    /**
     * Schedules the next link of the chain, deriving the delay from this task's mode:
     * <ul>
     *   <li><b>Fixed delay</b> — the configured gap measured from the completion of the previous
     *       run.</li>
     *   <li><b>Phase-anchored rate</b> — {@code nextRunTimeNanos} advanced by exactly one period
     *       from the previous slot; a run that overshot its slot skips the missed ticks (no
     *       back-to-back catch-up burst) and lands on the next slot of the original grid.</li>
     * </ul>
     * The chain ends silently when the executor shuts down.
     */
    private void scheduleNext() {
      long delayNanos;
      if (gapNanos > 0L) {
        long now = nanoSource.getAsLong();
        nextRunTimeNanos += gapNanos;
        if (nextRunTimeNanos - now <= 0) {
          // The previous run overshot one or more slots. Skip every missed slot
          // and stay on the ORIGINAL phase grid: resetting the anchor to
          // now + period would degrade the cadence to fixed-delay and lose the
          // grid the caller configured (an hourly boundary-aligned task would
          // drift by the execution time on every run).
          long missed = (now - nextRunTimeNanos) / gapNanos + 1L;
          nextRunTimeNanos += missed * gapNanos;
        }
        delayNanos = nextRunTimeNanos - now;
      } else {
        delayNanos = -gapNanos;
      }
      scheduleLink(delayNanos, false);
    }

    /**
     * Schedules one link.
     *
     * <p>A later link ends silently when the executor is shutting down: the chain has already run
     * and its future reports done. The first link follows the {@code ScheduledExecutorService}
     * contract instead — a submission to a shut-down executor throws
     * {@link RejectedExecutionException} — whether the chain observes the shutdown here
     * ({@code TERMINATED}) or in the guard below. A chain cancelled before its first run still
     * ends silently (the caller cancelled it, the executor did not refuse it).
     *
     * @param delayNanos the delay before this link
     * @param initial    whether this is the first link of a new chain
     * @throws RejectedExecutionException when {@code initial} is true and the executor is shut down
     */
    private void scheduleLink(long delayNanos, boolean initial) {
      int code = stateCode();
      if (code != ACTIVE) {
        unregister();
        if (initial && code == TERMINATED) {
          // shutdown() terminated this chain between its registration and this first link, so the
          // task was never scheduled. Report it the same way as the shutdown guard below instead
          // of letting the caller believe a periodic task is running.
          throw new RejectedExecutionException("PeriodicScheduler is shut down");
        }
        return;
      }
      if (closing || isShutdown()) {
        // The executor refused the chain while it was healthy: terminal end,
        // visible through isDone().
        PERIODIC_STATE.compareAndSet(this, ACTIVE, TERMINATED);
        unregister();
        if (initial) {
          throw new RejectedExecutionException("PeriodicScheduler is shut down");
        }
        return;
      }
      try {
        // decorateTask installs `current` before delayedExecute enqueues the link. Assigning the
        // return value here would republish a link that an immediate run has already superseded.
        var unused = schedule(this, delayNanos, TimeUnit.NANOSECONDS);
      } catch (RejectedExecutionException e) {
        // Executor is shutting down; the chain ends terminally. decorateTask has already
        // installed a wrapper the queue never accepted: terminate() cancels it and keeps the
        // reference so getDelay() does not switch the chain back to "never scheduled".
        terminate();
        if (initial) {
          throw e;
        }
        return;
      }
      // cancel()/terminate()/shutdown() may have raced the assignment above: they cancelled the
      // OLD link while this new one was being queued. The state code and the closing flag are the
      // authority — terminate() drops the freshly queued link too, or it (and every object the
      // task closes over) lingers in the delay queue for its full period before the run() guard
      // discards it.
      if (stateCode() != ACTIVE || closing) {
        terminate();
        if (initial && stateCode() == TERMINATED) {
          // A concurrent shutdown() won the race after the checks above and terminated this chain
          // before the link was queued. The first link follows the ScheduledExecutorService
          // contract — a submission to a shut-down executor throws — rather than handing the caller
          // a silent, already-terminal future it would believe is a running periodic task.
          throw new RejectedExecutionException("PeriodicScheduler is shut down");
        }
      }
    }

    /**
     * Terminal end of the chain at executor shutdown: mark it done, drop the
     * queued next link (a running link is left to finish) and deregister it.
     * Idempotent.
     */
    private void terminate() {
      int code = stateCode();
      if (code == ACTIVE) {
        PERIODIC_STATE.compareAndSet(this, ACTIVE, TERMINATED);
        // Re-read: a concurrent cancel(true) wins over the shutdown transition
        // and must keep its interrupt request.
        code = stateCode();
      }
      finish(code);
    }

    /**
     * Cancels the queued or running link with the terminal code's interrupt request and
     * drops the chain from the registry. The caller owns the state transition.
     *
     * @param code the terminal state observed after the transition
     */
    private void finish(int code) {
      ScheduledFuture<?> link = current;
      if (link != null) {
        // Best-effort cancellation of the link that is currently queued or running. The return
        // value is deliberately ignored: it only reflects the state of that single link (a
        // running link cannot be cancelled without interruption), while the chain itself is
        // already stopped by the state code.
        link.cancel(code == CANCELLED_INTERRUPT);
      }
      unregister();
    }

    /**
     * Removes this chain from the registry. Every terminal path funnels through here, so this
     * also releases {@link #get()}. Safe to call multiple times — a chain that already
     * deregistered is a no-op.
     */
    private void unregister() {
      chains.remove(command, this);
      terminal.countDown();
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
      // Future contract: a chain that already stopped cannot be cancelled again.
      // One CAS publishes the cancellation and the interrupt request together,
      // so no monitor is needed and the compensating cancel cannot observe a
      // half-written pair.
      int target = mayInterruptIfRunning ? CANCELLED_INTERRUPT : CANCELLED_NO_INTERRUPT;
      if (!PERIODIC_STATE.compareAndSet(this, ACTIVE, target)) {
        return false;
      }
      finish(target);
      return true;
    }

    @Override
    public boolean isCancelled() {
      return (stateCode() & CANCELLED_BIT) != 0;
    }

    @Override
    public boolean isDone() {
      // Terminal state only: a periodic chain is done when it has stopped for
      // good — cancelled, or ended by executor shutdown. Judging the current
      // link instead would read done between a link finishing and
      // scheduleNext() swapping in the next one (false → true → false on a
      // healthy chain).
      return stateCode() != ACTIVE;
    }

    @Override
    public Void get() throws InterruptedException {
      terminal.await();
      return settled();
    }

    @Override
    public Void get(long timeout, @NonNull TimeUnit unit) throws InterruptedException, TimeoutException {
      if (!terminal.await(timeout, unit)) {
        throw new TimeoutException("periodic task did not terminate within the timeout");
      }
      return settled();
    }

    /** The chain's post-terminal result: {@code null}, or the cancellation the {@code Future} contract requires. */
    private Void settled() {
      if (isCancelled()) {
        throw new CancellationException("periodic task was cancelled");
      }
      return null;
    }

    @Override
    public long getDelay(@NonNull TimeUnit unit) {
      ScheduledFuture<?> link = current;
      return link != null ? link.getDelay(unit) : 0L;
    }

    @Override
    public int compareTo(@NonNull Delayed other) {
      // compareTo contract: identity compares equal without consulting getDelay().
      return other == this ? 0 : Long.compare(getDelay(TimeUnit.NANOSECONDS), other.getDelay(TimeUnit.NANOSECONDS));
    }
  }
}
