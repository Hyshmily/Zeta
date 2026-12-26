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

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** Seat conservation, event identity, version causality, and repair contracts for {@link HotKeyRegistry}. */
@ZetaContractTest
class HotKeyRegistryTest {

  private static final WorkerDetectionMetrics METRICS = new WorkerDetectionMetrics(null);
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

  private static HotKeyRegistry registry(int capacity, AtomicLong windowSum) {
    return new HotKeyRegistry(capacity, METRICS, new AtomicLong(), (key, now) -> windowSum.get(), new CoolingWheels(1));
  }

  private static RuleBinding binding(HotKeyRule rule) {
    RuleSet set = RuleSet.of(List.of(rule), DEFAULT);
    return Objects.requireNonNull(new RuleResolver(set, 1, METRICS).binding(rule.id()));
  }

  private static ZetaDecision promote(HotKeyRegistry registry, String key, HotKeyRule rule) {
    HE entry = registry.promote(key, binding(rule));
    return entry == null ? null : ZetaDecision.hot(entry.key(), entry.version());
  }

  private static HotKeyRule lowQps(long hotCount, long coolCount, long lowQpsForMs) {
    return new HotKeyRule("low", MatchType.PREFIX, "k", 0, 0, hotCount, coolCount, lowQpsForMs, 100L, null);
  }

  private static void assertConserved(HotKeyRegistry registry) {
    assertThat(registry.availableSeats() + registry.size()).isEqualTo(registry.capacity());
  }

  @Test
  void promotesAnEligibleBinding() {
    HotKeyRule rule = lowQps(5, 2, 1_000);
    HotKeyRegistry registry = registry(2, new AtomicLong(0));
    ZetaDecision decision = promote(registry, "k1", rule);

    assertThat(decision).isNotNull();
    assertThat(decision.kind()).isEqualTo(DecisionKind.HOT);
    assertThat(decision.decisionVersion()).isEqualTo(1L);
    assertThat(registry.isHot("k1")).isTrue();
    assertConserved(registry);
  }

  @Test
  void refusesNewKeysAtCapacityWithoutEvictingExistingOnes() {
    HotKeyRule rule = lowQps(5, 2, 1_000);
    HotKeyRegistry registry = registry(1, new AtomicLong(0));

    assertThat(promote(registry, "a", rule)).isNotNull();
    assertThat(promote(registry, "b", rule)).isNull();
    assertThat(registry.isHot("a")).isTrue();
    assertThat(registry.rejected()).isEqualTo(1);
    assertConserved(registry);
  }

  @Test
  void aPromotionIsCurrentOnlyWhileItsEntryOwnsTheSeat() {
    HotKeyRule rule = lowQps(5, 2, 1_000);
    HotKeyRegistry registry = registry(2, new AtomicLong(0));
    ZetaDecision first = promote(registry, "k1", rule);

    assertThat(first).isNotNull();
    assertThat(registry.isCurrent("k1", first.decisionVersion())).isTrue();

    registry.abort("k1", first.decisionVersion());
    assertThat(registry.isCurrent("k1", first.decisionVersion())).isFalse();

    ZetaDecision second = promote(registry, "k1", rule);
    assertThat(second).isNotNull();
    assertThat(registry.isCurrent("k1", second.decisionVersion())).isTrue();
    assertThat(registry.isCurrent("k1", first.decisionVersion())).isFalse();
  }

  @Test
  void abortReturnsTheSeatKeepsTheInvariantAndUnschedulesTheCheck() {
    HotKeyRule rule = lowQps(5, 2, 1_000);
    HotKeyRegistry registry = registry(1, new AtomicLong(0));
    ZetaDecision promotion = promote(registry, "a", rule);
    assertThat(promotion).isNotNull();

    registry.abort("a", promotion.decisionVersion());

    assertThat(registry.isHot("a")).isFalse();
    assertConserved(registry);
    assertThat(promote(registry, "a", rule)).isNotNull();
  }

  @Test
  void abortOfAStaleVersionLeavesTheEntryAlone() {
    HotKeyRule rule = lowQps(5, 2, 1_000);
    HotKeyRegistry registry = registry(1, new AtomicLong(0));
    promote(registry, "a", rule);
    registry.abort("a", 999L);

    assertThat(registry.isHot("a")).isTrue();
    assertConserved(registry);
  }

  @Test
  void aFiredCheckCoolsTheKeyExactlyOnce(VirtualClock clock) {
    HotKeyRule rule = lowQps(5, 2, 0);
    HotKeyRegistry registry = registry(1, new AtomicLong(0));
    assertThat(promote(registry, "k1", rule)).isNotNull();
    HE entry = registry.entry("k1");
    clock.advanceMono(Duration.ofMillis(100));

    ZetaDecision first = registry.evaluate(entry);
    ZetaDecision second = registry.evaluate(entry);

    assertThat(first).isNotNull();
    assertThat(first.kind()).isEqualTo(DecisionKind.COOL);
    assertThat(second).isNull();
    assertThat(entry.retired()).isTrue();
    assertThat(entry.belowSince()).isEqualTo(HE.NOT_BELOW);
    assertConserved(registry);
  }

  @Test
  void aCooledEntryCannotReleaseTheSeatTwice(VirtualClock clock) {
    HotKeyRule rule = lowQps(5, 2, 0);
    HotKeyRegistry registry = registry(1, new AtomicLong(0));
    assertThat(promote(registry, "k1", rule)).isNotNull();
    HE entry = registry.entry("k1");
    clock.advanceMono(Duration.ofMillis(100));

    assertThat(registry.evaluate(entry)).isNotNull();
    assertThat(registry.evaluate(entry)).isNull();
    assertConserved(registry);
  }

  @Test
  void aStaleEventForACooledAndRepromotedKeyIsIgnored(VirtualClock clock) {
    HotKeyRule rule = lowQps(5, 2, 0);
    HotKeyRegistry registry = registry(1, new AtomicLong(0));
    assertThat(promote(registry, "k1", rule)).isNotNull();
    HE previous = registry.entry("k1");
    clock.advanceMono(Duration.ofMillis(100));
    assertThat(registry.evaluate(previous)).isNotNull();

    assertThat(promote(registry, "k1", rule)).isNotNull();
    assertThat(registry.evaluate(previous)).isNull();
    assertThat(registry.isHot("k1")).isTrue();
    assertConserved(registry);
  }

  @Test
  void lowQpsDwellStartsOnTheFirstBelowBandCheckAndCoolsWhenItElapses(VirtualClock clock) {
    AtomicLong windowSum = new AtomicLong(3);
    HotKeyRule rule = lowQps(5, 3, 1_000);
    HotKeyRegistry registry = registry(1, windowSum);
    assertThat(promote(registry, "k1", rule)).isNotNull();
    HE entry = registry.entry("k1");

    clock.advanceMono(Duration.ofMillis(100));
    assertThat(registry.evaluate(entry)).isNull();
    assertThat(entry.belowSince()).isEqualTo(HE.NOT_BELOW);

    windowSum.set(0);
    clock.advanceMono(Duration.ofMillis(100));
    long expectedStart = clock.monoMillis();
    assertThat(registry.evaluate(entry)).isNull();
    assertThat(entry.belowSince()).isEqualTo(expectedStart);

    clock.advanceMono(Duration.ofMillis(400));
    assertThat(registry.evaluate(entry)).isNull();

    clock.advanceMono(Duration.ofMillis(600));
    ZetaDecision cool = registry.evaluate(entry);
    assertThat(cool).isNotNull();
    assertThat(cool.kind()).isEqualTo(DecisionKind.COOL);
    assertConserved(registry);
  }

  /** Negative monotonic instants are valid dwell starts distinct from the sentinel. */
  @Test
  void lowQpsDwellUsesANegativeMonotonicTimestampVerbatim() {
    TimeSource.freeze(1L, -10_000L);
    try {
      HotKeyRule rule = lowQps(5, 3, 1_000);
      HotKeyRegistry registry = registry(1, new AtomicLong(0));
      assertThat(promote(registry, "k1", rule)).isNotNull();
      HE entry = registry.entry("k1");

      TimeSource.freeze(1L, -9_900L);
      assertThat(registry.evaluate(entry)).isNull();
      assertThat(entry.belowSince()).isEqualTo(-9_900L);

      TimeSource.freeze(1L, -8_900L);
      ZetaDecision cool = registry.evaluate(entry);
      assertThat(cool).isNotNull();
      assertThat(cool.kind()).isEqualTo(DecisionKind.COOL);
      assertConserved(registry);
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  void recoveryClearsTheDwellClock(VirtualClock clock) {
    AtomicLong windowSum = new AtomicLong(0);
    HotKeyRule rule = lowQps(5, 3, 1_000);
    HotKeyRegistry registry = registry(1, windowSum);
    assertThat(promote(registry, "k1", rule)).isNotNull();
    HE entry = registry.entry("k1");

    clock.advanceMono(Duration.ofMillis(100));
    assertThat(registry.evaluate(entry)).isNull();
    assertThat(entry.belowSince()).isNotEqualTo(HE.NOT_BELOW);

    windowSum.set(3);
    clock.advanceMono(Duration.ofMillis(100));
    assertThat(registry.evaluate(entry)).isNull();
    assertThat(entry.belowSince()).isEqualTo(HE.NOT_BELOW);
  }

  @Test
  void aSaturatedExpireDeadlineStaysFutureInsteadOfCoolingImmediately() {
    TimeSource.freeze(1L, 2L);
    try {
      HotKeyRule rule = new HotKeyRule("expire", MatchType.PREFIX, "k", 0, 0, 5, 0L, 0L, Long.MAX_VALUE - 1L, null);
      HotKeyRegistry registry = registry(1, new AtomicLong(1_000));
      assertThat(promote(registry, "k1", rule)).isNotNull();
      HE entry = registry.entry("k1");
      assertThat(entry.nextCheckAt()).isEqualTo(Long.MAX_VALUE);

      assertThat(registry.evaluate(entry)).isNull();
      assertThat(registry.isHot("k1")).isTrue();
      assertConserved(registry);
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  void aSaturatedLowQpsDwellDeadlineReArmsAtTheNextCheck() {
    TimeSource.freeze(1L, 2L);
    try {
      HotKeyRule rule = lowQps(5, 2, Long.MAX_VALUE - 1);
      HotKeyRegistry registry = registry(1, new AtomicLong(0));
      assertThat(promote(registry, "k1", rule)).isNotNull();
      HE entry = registry.entry("k1");

      TimeSource.freeze(1L, 102L);
      assertThat(registry.evaluate(entry)).isNull();
      assertThat(entry.belowSince()).isEqualTo(102L);
      assertThat(entry.nextCheckAt()).isEqualTo(202L);
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  void expireCoolsOnTheDeadlineEvenWhileTheWindowIsHot(VirtualClock clock) {
    HotKeyRule rule = new HotKeyRule("expire", MatchType.PREFIX, "k", 0, 0, 5, 0L, 0L, 1_000L, null);
    HotKeyRegistry registry = registry(1, new AtomicLong(1_000));
    assertThat(promote(registry, "k1", rule)).isNotNull();
    HE entry = registry.entry("k1");

    clock.advanceMono(Duration.ofMillis(500));
    assertThat(registry.evaluate(entry)).isNull();

    clock.advanceMono(Duration.ofMillis(500));
    ZetaDecision cool = registry.evaluate(entry);
    assertThat(cool).isNotNull();
    assertThat(cool.kind()).isEqualTo(DecisionKind.COOL);
    assertConserved(registry);
  }

  @Test
  void aWheelFiredCheckRecordsItsLatenessAndRepairLeavesTheLinkedNodeAlone(VirtualClock clock) {
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    try {
      WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(meterRegistry);
      HotKeyRule rule = new HotKeyRule("expire", MatchType.PREFIX, "k", 0, 0, 5, 0L, 0L, 10_000L, null);
      RuleSet set = RuleSet.of(List.of(rule), DEFAULT);
      RuleBinding binding = Objects.requireNonNull(new RuleResolver(set, 2, metrics).binding("expire"));
      HotKeyRegistry registry = new HotKeyRegistry(
        2,
        metrics,
        new AtomicLong(),
        (key, now) -> 0L,
        new CoolingWheels(1)
      );
      assertThat(registry.promote("k1", binding)).isNotNull();
      assertThat(registry.promote("k2", binding)).isNotNull();
      HE first = registry.entry("k1");

      clock.advanceMono(Duration.ofMillis(10_050));
      assertThat(registry.evaluate(first)).isNotNull();
      assertThat(meterRegistry.get(WorkerDetectionMetrics.METRIC_COOLING_LATENESS).timer().count()).isEqualTo(1);
      assertThat(
        meterRegistry.get(WorkerDetectionMetrics.METRIC_COOLING_LATENESS).timer().max(TimeUnit.MILLISECONDS)
      ).isGreaterThanOrEqualTo(50.0d);

      clock.advanceMono(Duration.ofMillis(1_000));
      assertThat(registry.repair()).isZero();
      assertThat(meterRegistry.get(WorkerDetectionMetrics.METRIC_COOLING_LATENESS).timer().count()).isEqualTo(1);
    } finally {
      meterRegistry.close();
    }
  }

  @Test
  void aRepairBetweenTheWheelHandoffAndTheEvaluationDefersToTheOwner(VirtualClock clock) {
    HotKeyRule rule = lowQps(5, 3, 1_000);
    CoolingWheels wheels = new CoolingWheels(1);
    HotKeyRegistry registry = new HotKeyRegistry(2, METRICS, new AtomicLong(), (key, now) -> 1_000L, wheels);
    assertThat(promote(registry, "k1", rule)).isNotNull();
    HE entry = registry.entry("k1");
    TimerWheel wheel = wheels.wheel(0);

    clock.advanceMono(Duration.ofMillis(1_200));
    long now = clock.monoMillis();
    wheel.advance(now);
    assertThat(wheel.pollDetached()).isSameAs(entry);
    assertThat(registry.repair()).isZero();
    assertThat(entry.wheelState).isEqualTo(TimerWheel.DETACHED);

    assertThat(registry.evaluate(entry)).isNull();
    assertThat(entry.nextCheckAt()).isEqualTo(now + 100L);
    assertThat(entry.wheelState).isEqualTo(TimerWheel.SCHEDULED);
    assertThat(wheel.scheduledCount()).isEqualTo(1);
    assertThat(registry.isHot("k1")).isTrue();
    assertConserved(registry);
  }

  @Test
  void repairRelinksAFailedEvaluationImmediately(VirtualClock clock) {
    HotKeyRule rule = lowQps(5, 3, 1_000);
    CoolingWheels wheels = new CoolingWheels(1);
    AtomicBoolean first = new AtomicBoolean(true);
    HotKeyRegistry registry = new HotKeyRegistry(
      2,
      METRICS,
      new AtomicLong(),
      (key, now) -> {
        if (first.compareAndSet(true, false)) {
          throw new IllegalStateException("window read failed");
        }
        return 0L;
      },
      wheels
    );
    assertThat(promote(registry, "k1", rule)).isNotNull();
    HE entry = registry.entry("k1");
    long due = entry.nextCheckAt();
    long now = due + 500L;
    TimerWheel wheel = wheels.wheel(0);

    clock.advanceMono(Duration.ofMillis(600));
    wheel.advance(now);
    assertThat(wheel.pollDetached()).isSameAs(entry);
    assertThatThrownBy(() -> registry.evaluate(entry)).isInstanceOf(IllegalStateException.class);
    assertThat(entry.wheelState).isEqualTo(TimerWheel.UNSCHEDULED);
    assertThat(entry.nextCheckAt()).isEqualTo(due);

    assertThat(registry.repair()).isEqualTo(1);
    assertThat(entry.wheelState).isEqualTo(TimerWheel.DETACHED);
    assertThat(wheel.pollDetached()).isNull();
    wheel.advance(now);
    assertThat(wheel.pollDetached()).isSameAs(entry);
    assertThat(registry.isHot("k1")).isTrue();
    assertConserved(registry);
  }

  @Test
  void repairLeavesALinkedCheckToTheWheel(VirtualClock clock) {
    HotKeyRule rule = new HotKeyRule("expire", MatchType.PREFIX, "k", 0, 0, 5, 0L, 0L, 10_000L, null);
    HotKeyRegistry registry = registry(2, new AtomicLong(1_000));
    promote(registry, "k1", rule);
    promote(registry, "k2", rule);
    HE first = registry.entry("k1");

    assertThat(registry.repair()).isZero();
    clock.advanceMono(Duration.ofMillis(10_000));
    assertThat(registry.repair()).isZero();
    clock.advanceMono(Duration.ofMillis(1_001));
    assertThat(registry.repair()).isZero();
    assertThat(first.wheelState).isEqualTo(TimerWheel.SCHEDULED);
    assertThat(registry.isHot("k1")).isTrue();
    assertConserved(registry);
  }

  /** A full seat table refuses a promotion without changing the HOT set. */
  @Test
  void aFullSeatTableRefusesPromotions() {
    HotKeyRule rule = lowQps(5, 2, 1_000);
    HotKeyRegistry registry = registry(1, new AtomicLong(0));
    assertThat(promote(registry, "resident", rule)).isNotNull();

    assertThat(promote(registry, "blocked", rule)).isNull();

    assertThat(registry.rejected()).isEqualTo(1L);
    assertThat(registry.isHot("blocked")).isFalse();
    assertConserved(registry);
  }

  /** At capacity, a new key is refused without acquiring the contended stripe lock. */
  @Test
  void lockFreeRefusalAtCapacityDoesNotBlockOnHeldStripeLock(VirtualClock clock) throws Exception {
    HotKeyRule rule = lowQps(5, 2, 1_000);
    RuleBinding ruleBinding = binding(rule);
    try (RaceGate gate = new RaceGate()) {
      HotKeyRegistry registry = new HotKeyRegistry(
        1,
        METRICS,
        new AtomicLong(),
        (key, now) -> {
          gate.arriveAndWait("inside-stripe");
          return 1_000L;
        },
        new CoolingWheels(1)
      );
      // "Aa" and "BB" share the exact same String.hashCode() (2112) and therefore the same stripe lock.
      HE resident = registry.promote("Aa", ruleBinding);
      assertThat(resident).isNotNull();
      clock.advanceMono(Duration.ofMillis(200));

      ExecutorService pool = Executors.newSingleThreadExecutor();
      try {
        Future<?> holder = pool.submit(() -> registry.evaluate(resident));
        try {
          gate.awaitArrivals("inside-stripe", 1);
          assertThat(registry.promote("BB", ruleBinding)).isNull();
          assertThat(registry.rejected()).isEqualTo(1L);
        } finally {
          gate.release("inside-stripe");
          holder.get(3, TimeUnit.SECONDS);
        }
      } finally {
        pool.shutdownNow();
        pool.awaitTermination(3, TimeUnit.SECONDS);
      }
      assertConserved(registry);
    }
  }
}
