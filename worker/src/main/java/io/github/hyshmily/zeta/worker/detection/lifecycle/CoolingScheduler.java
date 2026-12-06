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
package io.github.hyshmily.zeta.worker.detection.lifecycle;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.model.ZetaDecision;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.SmartLifecycle;

/**
 * Drives the cool-down checks: one thread per striped wheel, each advancing its wheel, draining the
 * due entries, and submitting whatever COOL decision the registry returns.
 *
 * <p>The schedule's operations are O(1) and allocation-free: a key's check is its
 * {@link HE} node, so a re-arm moves that node and a cool-down unlinks it. A
 * {@link TimerWheel} is advanced by a single owner, so {@code detection.cooling.threads} splits the
 * key space into independent wheels instead of sizing a pool of pollers
 * (design decisions: worker cooling).
 *
 * <p>The owners start in {@link #start()} and stop exactly once in {@link #shutdown()}, so the
 * container controls when a wheel begins to advance. The scheduler starts once per context: a
 * second start after a shutdown is not a supported lifecycle.
 */
@Slf4j
public class CoolingScheduler implements SmartLifecycle {

  private final DecisionDispatcher dispatcher;
  private final HotKeyRegistry registry;
  private final CoolingWheels wheels;

  @GuardedBy("this")
  private final List<Thread> threads = new ArrayList<>();

  private volatile boolean running;

  /** Whether {@link #shutdown()} already ran; guards the single stop against {@code stop()} + {@code @PreDestroy}. */
  @GuardedBy("this")
  private boolean stopped;

  /**
   * Creates the scheduler. The advancing threads start with the context lifecycle, so no wheel is
   * advanced while the remaining Worker beans are still being initialized.
   *
   * @param wheels     the striped cool-down wheels
   * @param registry   the HOT set the checks drive
   * @param dispatcher the single submission point for the resulting COOL decisions
   */
  public CoolingScheduler(CoolingWheels wheels, HotKeyRegistry registry, DecisionDispatcher dispatcher) {
    this.wheels = wheels;
    this.registry = registry;
    this.dispatcher = dispatcher;
  }

  /**
   * Advances one wheel and drains the entries it detached, evaluating each under the registry's
   * stripe lock and submitting any COOL decision. The inner loop checks {@code running} so a large
   * detached batch does not outlive shutdown.
   *
   * <p>This is the wheel owner's only exception boundary. A poisoned check is logged and the batch
   * continues on the next round; the entry is already unscheduled with its overdue deadline, so the
   * next repair sweep re-links it. A failure after a cool or re-arm has committed loses only that
   * COOL or sample, which the App's hard TTL or the next check bounds. A {@link VirtualMachineError}
   * is rethrown instead: a dead owner cannot be replaced, and the repair pass bounds the keys it
   * held by the App's hard TTL.
   *
   * @param wheel the wheel owned by this thread
   */
  private void loop(TimerWheel wheel) {
    while (running) {
      try {
        wheel.advance(TimeSource.monotonicMillis());
        HE entry;
        while (running && (entry = wheel.pollAndDetached()) != null) {
          evaluate(wheel, entry);
        }
        if (!running) {
          return;
        }
        wheel.awaitNext();
      } catch (InterruptedException e) {
        if (!running) {
          Thread.currentThread().interrupt();
          return;
        }
        log.warn("Cooling thread {} was interrupted while running; continuing", Thread.currentThread().getName());
      } catch (Throwable t) {
        if (t instanceof VirtualMachineError vme) {
          throw vme;
        }
        log.warn("Cooling wheel round failed", t);
      }
    }
  }

  /**
   * Evaluates one due check and submits its COOL. The two steps fail independently: an evaluation
   * that fails before its verdict commits leaves the entry for the repair pass, while a failure
   * after a cool or re-arm has committed loses only that COOL or sample. A failed submission loses
   * only this COOL.
   *
   * @param wheel the wheel this owner advances and that handed the entry over
   * @param entry the due entry
   */
  private void evaluate(TimerWheel wheel, HE entry) {
    // The entry came off this owner's wheel, so the registry evaluates it on that same wheel
    // instead of re-selecting one from the key's hash; the stripe lock is still the key's own.
    ZetaDecision decision = registry.evaluate(entry, wheel);
    if (decision != null) {
      dispatcher.submit(decision);
    }
  }

  /**
   * Starts one advancing thread per wheel after the context has published every bean. Called once;
   * a second call after {@link #shutdown()} is rejected instead of leaving wheels without an owner.
   */
  @Override
  public synchronized void start() {
    if (running) {
      return;
    }
    if (stopped) {
      throw new IllegalStateException("CoolingScheduler has already been shut down");
    }
    running = true;
    ZetaThreadFactory factory = new ZetaThreadFactory("zeta-worker-cool");
    for (int i = 0; i < wheels.size(); i++) {
      TimerWheel wheel = wheels.wheel(i);
      Thread thread = factory.newThread(() -> loop(wheel));
      threads.add(thread);
      thread.start();
    }
  }

  @Override
  public void stop() {
    shutdown();
  }

  @Override
  public boolean isRunning() {
    return running;
  }

  /**
   * Stops before the dispatcher ({@code MAX_VALUE - 20}) so no COOL is submitted during its final
   * drain.
   */
  @Override
  public int getPhase() {
    return Integer.MAX_VALUE - 10;
  }

  /**
   * Stops the wheel owners once, whether reached through {@link #stop()} or singleton destruction.
   * A second call returns immediately, so a blocked send cannot make context close wait the
   * same bounded join twice.
   *
   * <p>The stop is recorded even when no thread was ever started: a {@code @PreDestroy} that runs
   * before {@link #start()} — a context that failed while initializing — must leave this scheduler
   * permanently stopped, exactly as {@link DecisionDispatcher#shutdown()} does, instead of leaving a
   * silent restart available. The thread list is cleared with the snapshot, so the finished threads
   * are not retained for the life of the process.
   */
  @PreDestroy
  public void shutdown() {
    List<Thread> toJoin;
    synchronized (this) {
      running = false;
      stopped = true;
      if (threads.isEmpty()) {
        return;
      }
      toJoin = List.copyOf(threads);
      threads.clear();
    }

    wheels.signalAll();
    for (Thread thread : toJoin) {
      thread.interrupt();
    }

    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1L);
    boolean interrupted = false;
    for (Thread thread : toJoin) {
      long remaining = deadline - System.nanoTime();
      if (remaining <= 0L) {
        break;
      }
      try {
        TimeUnit.NANOSECONDS.timedJoin(thread, remaining);
      } catch (InterruptedException e) {
        interrupted = true;
      }
    }

    if (interrupted) {
      Thread.currentThread().interrupt();
    }
    for (Thread thread : toJoin) {
      if (thread.isAlive()) {
        log.warn(
          "Cooling thread {} did not stop within the shutdown join; it will discard further checks",
          thread.getName()
        );
      }
    }
  }

  /** @return checks currently linked in the cooling wheels */
  public int scheduled() {
    return wheels.scheduledCount();
  }
}
