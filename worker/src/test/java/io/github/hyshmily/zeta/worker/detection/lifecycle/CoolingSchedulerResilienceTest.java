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
import io.github.hyshmily.zeta.testkit.hygiene.GlobalUncaughtExceptionListener;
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
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Interrupt, RuntimeException, VirtualMachineError, and lifecycle guards on {@link CoolingScheduler}. */
@ZetaContractTest
class CoolingSchedulerResilienceTest {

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

  private WorkerDetectionMetrics metrics;
  private DecisionDispatcher dispatcher;
  private CoolingScheduler scheduler;
  private CoolingWheels wheels;

  @BeforeEach
  void setUp() {
    metrics = new WorkerDetectionMetrics(null);
    wheels = new CoolingWheels(1);
    dispatcher = mock(DecisionDispatcher.class);
  }

  @AfterEach
  void tearDown() {
    if (scheduler != null) {
      scheduler.shutdown();
    }
  }

  private RuleBinding lowQpsBinding() {
    HotKeyRule rule = new HotKeyRule("low", MatchType.PREFIX, "k", 0, 0, 5, 1, 0L, 50L, null);
    RuleResolver resolver = new RuleResolver(RuleSet.of(List.of(rule), DEFAULT), 8, metrics);
    return Objects.requireNonNull(resolver.binding("low"));
  }

  @Test
  void isolatesRuntimeExceptionPerEntryAndCoolsRemainingBatch(VirtualClock clock) {
    List<ZetaDecision> submitted = new CopyOnWriteArrayList<>();
    HotKeyRegistry registry = new HotKeyRegistry(
      8,
      metrics,
      new AtomicLong(),
      (key, now) -> {
        if ("k1".equals(key)) {
          throw new IllegalStateException("single-entry failure");
        }
        return 0L;
      },
      wheels
    );
    doAnswer(inv -> submitted.add(inv.getArgument(0)))
      .when(dispatcher)
      .submit(any(ZetaDecision.class));
    RuleBinding binding = lowQpsBinding();

    scheduler = new CoolingScheduler(wheels, registry, dispatcher);
    scheduler.start();

    assertThat(registry.promote("k1", binding)).isNotNull();
    assertThat(registry.promote("k2", binding)).isNotNull();
    assertThat(registry.promote("k3", binding)).isNotNull();

    clock.advanceMono(Duration.ofMillis(50));
    wheels.signalAll();

    Await.until(() -> submitted.size() == 2);
    assertThat(submitted).allMatch(decision -> decision.kind() == DecisionKind.COOL);
    assertThat(registry.isHot("k1")).isTrue();
    assertThat(registry.isHot("k2")).isFalse();
    assertThat(registry.isHot("k3")).isFalse();
  }

  @Test
  void rethrowsVirtualMachineErrorInsteadOfSwallowingIt(VirtualClock clock) {
    AtomicBoolean thrown = new AtomicBoolean();
    HotKeyRegistry registry = new HotKeyRegistry(
      4,
      metrics,
      new AtomicLong(),
      (key, now) -> {
        if (thrown.compareAndSet(false, true)) {
          throw new InternalError("simulated vm failure");
        }
        return 0L;
      },
      wheels
    );
    RuleBinding binding = lowQpsBinding();

    scheduler = new CoolingScheduler(wheels, registry, dispatcher);
    scheduler.start();
    assertThat(registry.promote("k1", binding)).isNotNull();

    clock.advanceMono(Duration.ofMillis(50));
    wheels.signalAll();

    Await.until(
      () ->
        GlobalUncaughtExceptionListener.consumeMatching(
          "zeta-worker-cool-",
          error -> error instanceof InternalError && "simulated vm failure".equals(error.getMessage())
        ) >=
        1,
      Duration.ofSeconds(5)
    );
    assertThat(registry.isHot("k1")).isTrue();
  }

  @Test
  void startIsIdempotentWhileRunningAndThrowsAfterShutdown(VirtualClock clock) {
    HotKeyRegistry registry = new HotKeyRegistry(4, metrics, new AtomicLong(), (key, now) -> 0L, wheels);
    scheduler = new CoolingScheduler(wheels, registry, dispatcher);

    assertThat(scheduler.getPhase()).isEqualTo(Integer.MAX_VALUE - 10);
    scheduler.start();
    scheduler.start();
    assertThat(scheduler.isRunning()).isTrue();

    scheduler.shutdown();
    scheduler.shutdown();
    assertThat(scheduler.isRunning()).isFalse();
    assertThatThrownBy(scheduler::start)
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("already been shut down");
  }
}
