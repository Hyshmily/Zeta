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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The wheel thread fires due checks once, isolates failures/interrupts, and stops cleanly. */
@ZetaContractTest
class CoolingSchedulerTest {

  private static final HotKeyRule DEFAULT = new HotKeyRule(
    "defaults",
    MatchType.REGEX,
    ".*",
    Integer.MIN_VALUE,
    -1,
    1_000,
    0L,
    0L,
    60_000L,
    null
  );

  private SimpleMeterRegistry meterRegistry;
  private WorkerDetectionMetrics metrics;
  private DecisionDispatcher dispatcher;
  private CoolingScheduler scheduler;
  private HotKeyRegistry registry;
  private CoolingWheels wheels;
  private RuleBinding binding;

  @BeforeEach
  void setUp() {
    meterRegistry = new SimpleMeterRegistry();
    metrics = new WorkerDetectionMetrics(meterRegistry);
    wheels = new CoolingWheels(1);
    HotKeyRule rule = new HotKeyRule("expire", MatchType.PREFIX, "k", 0, 0, 1, 0L, 0L, 50L, null);
    binding = binding(rule);
    registry = new HotKeyRegistry(4, metrics, new AtomicLong(), (key, now) -> 0L, wheels);
    dispatcher = mock(DecisionDispatcher.class);
  }

  @AfterEach
  void tearDown() {
    if (scheduler != null) {
      scheduler.shutdown();
    }
    meterRegistry.close();
  }

  private RuleBinding binding(HotKeyRule hotKeyRule) {
    RuleSet set = RuleSet.of(List.of(hotKeyRule), DEFAULT);
    RuleResolver resolver = new RuleResolver(set, 4, metrics);
    return Objects.requireNonNull(resolver.binding(hotKeyRule.id()));
  }

  @Test
  void aDueCheckIsEvaluatedOnceAndItsCoolIsSubmitted(VirtualClock clock) {
    List<ZetaDecision> submitted = new CopyOnWriteArrayList<>();
    doAnswer(invocation -> submitted.add(invocation.getArgument(0)))
      .when(dispatcher)
      .submit(any(ZetaDecision.class));
    scheduler = new CoolingScheduler(wheels, registry, dispatcher);
    scheduler.start();
    assertThat(registry.promote("k1", binding)).isNotNull();
    assertThat(wheels.scheduledCount()).isEqualTo(1);

    clock.advanceMono(Duration.ofMillis(50));
    wheels.signalAll();

    Await.until(() -> submitted.size() == 1);
    assertThat(submitted.get(0).kind()).isEqualTo(DecisionKind.COOL);
    assertThat(registry.isHot("k1")).isFalse();
    assertThat(wheels.scheduledCount()).isZero();
  }

  /** A per-check Error is isolated so the wheel owner continues draining remaining due entries. */
  @Test
  void aFailingCheckDoesNotKillTheWheel(VirtualClock clock) {
    AtomicBoolean failed = new AtomicBoolean();
    List<ZetaDecision> submitted = new CopyOnWriteArrayList<>();
    HotKeyRule low = new HotKeyRule("low", MatchType.PREFIX, "k", 0, 0, 5, 1, 0L, 50L, null);
    RuleBinding lowBinding = binding(low);
    registry = new HotKeyRegistry(
      4,
      metrics,
      new AtomicLong(),
      (key, now) -> {
        if (failed.compareAndSet(false, true)) {
          throw new AssertionError("poisoned window read");
        }
        return 0L;
      },
      wheels
    );
    doAnswer(invocation -> submitted.add(invocation.getArgument(0)))
      .when(dispatcher)
      .submit(any(ZetaDecision.class));
    scheduler = new CoolingScheduler(wheels, registry, dispatcher);
    scheduler.start();

    assertThat(registry.promote("k1", lowBinding)).isNotNull();
    assertThat(registry.promote("k2", lowBinding)).isNotNull();
    clock.advanceMono(Duration.ofMillis(50));
    wheels.signalAll();

    Await.until(() -> submitted.size() == 1);
    assertThat(submitted.get(0).kind()).isEqualTo(DecisionKind.COOL);
    assertThat(registry.size()).as("the poisoned key stays hot and the other cooled").isEqualTo(1);
  }

  /** A failing submission is isolated so the wheel owner keeps draining the batch. */
  @Test
  void aFailingSubmissionDoesNotKillTheWheel(VirtualClock clock) {
    AtomicInteger attempts = new AtomicInteger();
    HotKeyRule low = new HotKeyRule("low", MatchType.PREFIX, "k", 0, 0, 5, 1, 0L, 50L, null);
    RuleBinding lowBinding = binding(low);
    doAnswer(invocation -> {
      if (attempts.incrementAndGet() == 1) {
        throw new AssertionError("poisoned submission");
      }
      return null;
    })
      .when(dispatcher)
      .submit(any(ZetaDecision.class));
    scheduler = new CoolingScheduler(wheels, registry, dispatcher);
    scheduler.start();

    assertThat(registry.promote("k1", lowBinding)).isNotNull();
    assertThat(registry.promote("k2", lowBinding)).isNotNull();
    clock.advanceMono(Duration.ofMillis(50));
    wheels.signalAll();

    Await.until(() -> attempts.get() == 2);
  }

  /** An interrupt while running is cleared and does not terminate the wheel owner. */
  @Test
  void anUnexpectedInterruptDoesNotKillTheWheel(VirtualClock clock) {
    AtomicBoolean interrupted = new AtomicBoolean();
    List<ZetaDecision> submitted = new CopyOnWriteArrayList<>();
    HotKeyRule low = new HotKeyRule("low", MatchType.PREFIX, "k", 0, 0, 5, 1, 0L, 50L, null);
    RuleBinding lowBinding = binding(low);
    registry = new HotKeyRegistry(
      4,
      metrics,
      new AtomicLong(),
      (key, now) -> {
        if (interrupted.compareAndSet(false, true)) {
          Thread.currentThread().interrupt();
        }
        return 0L;
      },
      wheels
    );
    doAnswer(invocation -> submitted.add(invocation.getArgument(0)))
      .when(dispatcher)
      .submit(any(ZetaDecision.class));
    scheduler = new CoolingScheduler(wheels, registry, dispatcher);
    scheduler.start();

    assertThat(registry.promote("k1", lowBinding)).isNotNull();
    clock.advanceMono(Duration.ofMillis(50));
    wheels.signalAll();
    Await.until(() -> submitted.size() == 1);

    assertThat(registry.promote("k2", lowBinding)).isNotNull();
    clock.advanceMono(Duration.ofMillis(50));
    wheels.signalAll();
    Await.until(() -> submitted.size() == 2);
    assertThat(submitted).allMatch(decision -> decision.kind() == DecisionKind.COOL);
  }

  /** Shutdown wakes a thread waiting on an empty wheel immediately. */
  @Test
  void shutdownWakesAnIdleThread(VirtualClock clock) {
    scheduler = new CoolingScheduler(wheels, registry, dispatcher);
    scheduler.start();

    long start = System.nanoTime();
    scheduler.shutdown();
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

    assertThat(elapsedMs).isLessThan(1_000L);
  }

  /** Shutdown before start leaves the scheduler permanently stopped. */
  @Test
  void aShutdownBeforeStartPermanentlyStopsTheScheduler(VirtualClock clock) {
    scheduler = new CoolingScheduler(wheels, registry, dispatcher);

    scheduler.shutdown();

    assertThat(scheduler.isRunning()).isFalse();
    assertThatThrownBy(scheduler::start)
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("already been shut down");
  }
}
