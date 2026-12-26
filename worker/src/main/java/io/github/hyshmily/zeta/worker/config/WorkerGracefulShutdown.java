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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.SmartLifecycle;

/**
 * First phase of Worker shutdown: marks readiness {@link ReadinessState#REFUSING_TRAFFIC} and
 * waits {@code drainDelayMs} so load balancers and DNS remove the pod before gRPC drains.
 */
@Internal
@Slf4j
public final class WorkerGracefulShutdown implements SmartLifecycle {

  /** Stops first in Spring's descending {@link SmartLifecycle} shutdown sequence. */
  public static final int PHASE = Integer.MAX_VALUE;

  private final ApplicationEventPublisher eventPublisher;
  private final LongConsumer pause;
  private final long drainDelayMs;

  private volatile boolean running;

  public WorkerGracefulShutdown(ApplicationEventPublisher eventPublisher, long drainDelayMs) {
    this(eventPublisher, drainDelayMs, WorkerGracefulShutdown::awaitDrain);
  }

  WorkerGracefulShutdown(ApplicationEventPublisher eventPublisher, long drainDelayMs, LongConsumer pause) {
    this.eventPublisher = eventPublisher;
    this.drainDelayMs = drainDelayMs;
    this.pause = pause;
  }

  private static void awaitDrain(long delayMs) {
    try {
      new CountDownLatch(1).await(delayMs, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Override
  public synchronized void start() {
    running = true;
  }

  @Override
  public synchronized void stop() {
    if (!running) {
      return;
    }
    running = false;
    AvailabilityChangeEvent.publish(eventPublisher, this, ReadinessState.REFUSING_TRAFFIC);
    if (drainDelayMs > 0L) {
      log.info(
        "Worker readiness marked REFUSING_TRAFFIC; waiting {}ms for DNS/endpoint removal before draining gRPC",
        drainDelayMs
      );
      pause.accept(drainDelayMs);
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
