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
package io.github.hyshmily.zeta.worker.config;

import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongConsumer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.SmartLifecycle;

/**
 * First phase of Worker shutdown: marks readiness {@link ReadinessState#REFUSING_TRAFFIC}, notifies
 * draining listeners (heartbeats), runs best-effort shutdown snapshot exports outside the lifecycle
 * lock, and waits out any remaining {@code drainDelayMs} (minus export duration) so load balancers
 * and DNS remove the pod before gRPC drains.
 */
@Internal
@Slf4j
public final class WorkerGracefulShutdown implements SmartLifecycle {

  /** Stops first in Spring's descending {@link SmartLifecycle} shutdown sequence. */
  public static final int PHASE = Integer.MAX_VALUE;

  private final ApplicationEventPublisher eventPublisher;
  private final ReentrantLock lock = new ReentrantLock();
  private final Runnable onShutdownExport;
  private final Runnable onDraining;
  private final LongConsumer pause;
  private final long drainDelayMs;

  private volatile boolean running;

  public WorkerGracefulShutdown(
    ApplicationEventPublisher eventPublisher,
    long drainDelayMs,
    Runnable onDraining,
    Runnable onShutdownExport
  ) {
    this(eventPublisher, drainDelayMs, onDraining, onShutdownExport, WorkerGracefulShutdown::awaitDrain);
  }

  WorkerGracefulShutdown(
    ApplicationEventPublisher eventPublisher,
    long drainDelayMs,
    Runnable onDraining,
    Runnable onShutdownExport,
    LongConsumer pause
  ) {
    this.eventPublisher = eventPublisher;
    this.drainDelayMs = drainDelayMs;
    this.onDraining = onDraining;
    this.onShutdownExport = onShutdownExport;
    this.pause = pause;
  }

  private static void awaitDrain(long delayMs) {
    try {
      boolean releasedEarly = new CountDownLatch(1).await(delayMs, TimeUnit.MILLISECONDS);
      if (releasedEarly) {
        log.debug("Graceful shutdown drain wait was released early");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Override
  public void start() {
    lock.lock();
    try {
      running = true;
    } finally {
      lock.unlock();
    }
  }

  @Override
  public void stop() {
    lock.lock();
    try {
      if (!running) {
        return;
      }
      running = false;
      AvailabilityChangeEvent.publish(eventPublisher, this, ReadinessState.REFUSING_TRAFFIC);
      onDraining.run();
    } finally {
      lock.unlock();
    }

    // Export outside lock after DRAINING heartbeats emit so disk fsync never stalls shutdown signalling.
    long exportStartMs = TimeSource.monotonicMillis();
    try {
      onShutdownExport.run();
    } catch (RuntimeException e) {
      log.warn("Shutdown snapshot export hook failed", e);
    }
    long exportElapsedMs = Math.max(0L, TimeSource.monotonicMillis() - exportStartMs);
    long remainingMs = Math.max(0L, drainDelayMs - exportElapsedMs);
    if (remainingMs > 0L) {
      log.info(
        "Worker readiness marked REFUSING_TRAFFIC; waiting {}ms for DNS/endpoint removal before draining gRPC (exportElapsed={}ms)",
        remainingMs,
        exportElapsedMs
      );
      pause.accept(remainingMs);
    }
  }

  @Override
  public boolean isRunning() {
    return running;
  }

  @Override
  public int getPhase() {
    return PHASE;
  }
}
