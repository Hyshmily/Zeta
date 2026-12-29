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
package io.github.hyshmily.zeta.worker.lifecycle;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Per-tenant Worker lifecycle state machine coordinating {@link WorkerState#WARMING},
 * {@link WorkerState#ACTIVE}, and {@link WorkerState#DRAINING}.
 *
 * <p>All transitions execute under {@link #transitionLock} and split wire-state publication from
 * {@link #isPromoteEnabled()} so {@code Heartbeat(ACTIVE)} is always enqueued ahead of any
 * decision promoted after warm-up completes. Post-activation work ({@code promoteWarmKeys} and
 * {@link #onActivated(Runnable)} hooks) runs on {@code activationExecutor} so the single-threaded
 * control scheduler remains O(1).
 *
 * <p>Warm-up countdown is armed lazily by {@link #armWarmup()} on the first opened App session or
 * first valid accepted report rather than at JVM boot.
 */
@Internal
@Slf4j
public final class WorkerLifecycle implements AutoCloseable {

  private final CopyOnWriteArrayList<Runnable> activatedHooks = new CopyOnWriteArrayList<>();
  private final Consumer<BooleanSupplier> promoteWarmKeys;
  private final ScheduledExecutorService controlScheduler;
  private final Consumer<WorkerState> emitHeartbeat;
  private final Object transitionLock = new Object();
  private final Executor activationExecutor;
  private final long warmupDurationMs;
  private final String appName;

  private volatile boolean promoteEnabled;
  private volatile boolean warmupArmed;
  private volatile WorkerState state;

  @GuardedBy("transitionLock")
  private @Nullable ScheduledFuture<?> warmupFuture;

  @GuardedBy("transitionLock")
  private long warmupEndsAtMonoMs;

  @GuardedBy("transitionLock")
  private boolean closed;

  /**
   * Creates a lifecycle controller for one tenant.
   *
   * @param appName            tenant identifier used for logs
   * @param warmupDurationMs   warm-up duration in milliseconds ({@code 0} starts directly in {@code ACTIVE})
   * @param controlScheduler   scheduler running the warm-up completion timer
   * @param activationExecutor off-control executor running warm-key promotion and activation hooks
   * @param emitHeartbeat      non-blocking callback enqueuing a heartbeat carrying the transition state
   * @param promoteWarmKeys    post-activation sweep promoting already-warm keys while the guard holds
   */
  public WorkerLifecycle(
    String appName,
    long warmupDurationMs,
    ScheduledExecutorService controlScheduler,
    Executor activationExecutor,
    Consumer<WorkerState> emitHeartbeat,
    Consumer<BooleanSupplier> promoteWarmKeys
  ) {
    if (warmupDurationMs < 0L) {
      throw new IllegalArgumentException("warmupDurationMs must be >= 0, got " + warmupDurationMs);
    }
    this.appName = Objects.requireNonNull(appName, "appName must not be null");
    this.warmupDurationMs = warmupDurationMs;
    this.controlScheduler = Objects.requireNonNull(controlScheduler, "controlScheduler must not be null");
    this.activationExecutor = Objects.requireNonNull(activationExecutor, "activationExecutor must not be null");
    this.emitHeartbeat = Objects.requireNonNull(emitHeartbeat, "emitHeartbeat must not be null");
    this.promoteWarmKeys = Objects.requireNonNull(promoteWarmKeys, "promoteWarmKeys must not be null");
    boolean startActive = warmupDurationMs == 0L;
    this.state = startActive ? WorkerState.ACTIVE : WorkerState.WARMING;
    this.promoteEnabled = startActive;
  }

  /** Returns the current wire-visible lifecycle state. */
  public WorkerState state() {
    return state;
  }

  /** Returns {@code true} when the lifecycle state is {@link WorkerState#ACTIVE}. */
  public boolean isActive() {
    return state == WorkerState.ACTIVE;
  }

  /**
   * Returns {@code true} only after {@code Heartbeat(ACTIVE)} has been enqueued and before
   * {@link #markDraining()} or {@link #close()} begins.
   */
  public boolean isPromoteEnabled() {
    return promoteEnabled;
  }

  /** Returns the configured warm-up duration in milliseconds ({@code 0} when disabled). */
  public long warmupDurationMs() {
    return warmupDurationMs;
  }

  /**
   * Returns remaining warm-up milliseconds: {@code 0} once {@code ACTIVE} or {@code DRAINING},
   * {@link #warmupDurationMs()} while awaiting the first session or report, or the remaining
   * countdown once armed.
   */
  public long warmupRemainingMs() {
    if (state != WorkerState.WARMING) {
      return 0L;
    }
    synchronized (transitionLock) {
      if (state != WorkerState.WARMING) {
        return 0L;
      }
      return warmupArmed ? Math.max(0L, warmupEndsAtMonoMs - TimeSource.monotonicMillis()) : warmupDurationMs;
    }
  }

  /** Registers a hook executed on {@code activationExecutor} after transitioning to {@code ACTIVE}. */
  public void onActivated(Runnable hook) {
    activatedHooks.add(Objects.requireNonNull(hook, "hook must not be null"));
  }

  /**
   * Idempotently starts the warm-up timer on the first opened App session or first valid accepted
   * report. A no-op when warm-up is disabled, already armed, draining, or closed.
   */
  public void armWarmup() {
    if (warmupArmed || state != WorkerState.WARMING) {
      return;
    }
    synchronized (transitionLock) {
      if (closed || warmupArmed || state != WorkerState.WARMING) {
        return;
      }
      long deadline = TimeSource.monotonicMillis() + warmupDurationMs;
      try {
        warmupFuture = controlScheduler.schedule(this::completeWarmup, warmupDurationMs, TimeUnit.MILLISECONDS);
        warmupEndsAtMonoMs = deadline;
        warmupArmed = true;
        log.info("Worker warm-up armed for tenant '{}' ({}ms)", appName, warmupDurationMs);
      } catch (RejectedExecutionException e) {
        log.debug("Warm-up scheduling rejected for tenant '{}': {}", appName, e.getMessage());
      }
    }
  }

  /**
   * Transitions to {@link WorkerState#DRAINING}, clears {@link #isPromoteEnabled()}, cancels any
   * pending warm-up timer, and immediately enqueues a {@code DRAINING} heartbeat.
   */
  public void markDraining() {
    synchronized (transitionLock) {
      if (state == WorkerState.DRAINING) {
        return;
      }
      promoteEnabled = false;
      state = WorkerState.DRAINING;
      warmupEndsAtMonoMs = 0L;
      cancelWarmupFuture();
      emitHeartbeatSafely(WorkerState.DRAINING);
    }
    log.info("Worker entered DRAINING state for tenant '{}'", appName);
  }

  /** Cancels any pending warm-up timer and halts promotions during teardown. */
  @Override
  public void close() {
    synchronized (transitionLock) {
      if (closed) {
        return;
      }
      closed = true;
      promoteEnabled = false;
      state = WorkerState.DRAINING;
      warmupEndsAtMonoMs = 0L;
      cancelWarmupFuture();
    }
  }

  private void completeWarmup() {
    synchronized (transitionLock) {
      if (closed || state != WorkerState.WARMING) {
        return;
      }
      warmupFuture = null;
      warmupEndsAtMonoMs = 0L;
      state = WorkerState.ACTIVE;
      // Enqueue Heartbeat(ACTIVE) before enabling promotions so HOT cannot overtake it on any shard FIFO.
      emitHeartbeatSafely(WorkerState.ACTIVE);
      promoteEnabled = true;
    }
    log.info("Worker warm-up completed for tenant '{}'; state=ACTIVE", appName);
    try {
      activationExecutor.execute(this::runActivation);
    } catch (RejectedExecutionException e) {
      log.debug("Activation sweep rejected for tenant '{}': {}", appName, e.getMessage());
    }
  }

  private void runActivation() {
    if (!promoteEnabled || state != WorkerState.ACTIVE) {
      return;
    }
    try {
      promoteWarmKeys.accept(this::isPromoteEnabled);
    } catch (RuntimeException e) {
      log.error("Warm-key promotion failed for tenant '{}'", appName, e);
    }
    for (Runnable hook : activatedHooks) {
      if (!promoteEnabled || state != WorkerState.ACTIVE) {
        return;
      }
      try {
        hook.run();
      } catch (RuntimeException e) {
        log.error("Worker activation hook failed for tenant '{}'", appName, e);
      }
    }
  }

  private void emitHeartbeatSafely(WorkerState transitionState) {
    try {
      emitHeartbeat.accept(transitionState);
    } catch (RuntimeException e) {
      log.warn("Lifecycle transition heartbeat failed for tenant '{}'", appName, e);
    }
  }

  @GuardedBy("transitionLock")
  private void cancelWarmupFuture() {
    ScheduledFuture<?> pending = warmupFuture;
    warmupFuture = null;
    if (pending != null) {
      pending.cancel(false);
    }
  }
}
