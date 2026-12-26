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

import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Exact firing, cascading, unlinking, and wait-bound contracts for {@link TimerWheel}. */
@ZetaContractTest
class TimerWheelTest {

  private static final HotKeyRule RULE = new HotKeyRule("test", MatchType.PREFIX, "k", 0, 0, 1, 0L, 0L, 60_000L, null);
  private static final RuleBinding BINDING = Objects.requireNonNull(
    new RuleResolver(RuleSet.of(List.of(), RULE), 4, new WorkerDetectionMetrics(null)).binding(RULE.id())
  );

  private static HE entry(String key, long dueMs) {
    HE entry = new HE(key, BINDING, 0L, 1L);
    entry.nextCheckAt = dueMs;
    return entry;
  }

  @Test
  void firesEveryLevelAtItsExactMillisecond() {
    TimeSource.freeze(1L, 0L);
    try {
      TimerWheel wheel = new TimerWheel();
      int count = 500;
      int[] due = new int[count];
      for (int i = 0; i < count; i++) {
        due[i] = 1 + ((i * 137) % 5_000);
        wheel.schedule(entry("k" + i, due[i]));
      }

      int fired = 0;
      long maxLateness = 0;
      for (long now = 1; now <= 6_000; now++) {
        wheel.advance(now);
        HE node;
        while ((node = wheel.pollDetached()) != null) {
          int index = Integer.parseInt(node.key().substring(1));
          assertThat(node.nextCheckAt).isEqualTo(due[index]);
          assertThat(now).isGreaterThanOrEqualTo(node.nextCheckAt);
          maxLateness = Math.max(maxLateness, now - node.nextCheckAt);
          fired++;
        }
      }
      assertThat(fired).isEqualTo(count);
      assertThat(maxLateness).isZero();
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  void aLongDeadlineIsCascadedDownToItsMillisecond() {
    TimeSource.freeze(1L, 0L);
    try {
      TimerWheel wheel = new TimerWheel();
      HE node = entry("k", 600_000L);
      wheel.schedule(node);

      wheel.advance(599_999L);
      assertThat(wheel.pollDetached()).isNull();

      wheel.advance(600_000L);
      assertThat(wheel.pollDetached()).isSameAs(node);
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  void aDeadlineBeyondTheHorizonSurvivesRepeatedTopRotations() {
    TimeSource.freeze(1L, 0L);
    try {
      TimerWheel wheel = new TimerWheel();
      HE node = entry("k", 7_200_000L);
      wheel.schedule(node);

      for (long now = 524_288L; now <= 6_815_744L; now += 524_288L) {
        wheel.advance(now);
        assertThat(wheel.pollDetached()).as("fired early at %d ms", now).isNull();
      }

      wheel.advance(7_199_999L);
      assertThat(wheel.pollDetached()).isNull();

      wheel.advance(7_200_000L);
      assertThat(wheel.pollDetached()).isSameAs(node);
      assertThat(wheel.scheduledCount()).isZero();
    } finally {
      TimeSource.unfreeze();
    }
  }

  /** Permits released while the owner is awake are drained before sleeping toward the next deadline. */
  @Test
  void awaitNextDoesNotSpinThroughStaleWakeups() throws Exception {
    TimeSource.freeze(1L, 0L);
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try (RaceGate gate = new RaceGate()) {
      TimerWheel wheel = new TimerWheel();
      wheel.schedule(entry("a", 10_000L));
      wheel.schedule(entry("b", 10_000L));
      wheel.schedule(entry("c", 10_000L));

      AtomicReference<Thread> waiterRef = new AtomicReference<>();
      Future<?> waiter = pool.submit(() -> {
        waiterRef.set(Thread.currentThread());
        try {
          wheel.awaitNext();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });

      Await.until(() -> {
        Thread thread = waiterRef.get();
        return thread != null && thread.getState() == Thread.State.TIMED_WAITING;
      });
      gate.assertBlocked(waiter, Duration.ofMillis(100));
      waiter.cancel(true);
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(2, TimeUnit.SECONDS);
      TimeSource.unfreeze();
    }
  }

  /** Wait duration subtracts elapsed batch time from the wheel clock deadline. */
  @Test
  void awaitNextSleepsOnlyTheRemainingTimeAfterTheBatch() throws Exception {
    TimeSource.freeze(1L, 0L);
    try {
      TimerWheel wheel = new TimerWheel();
      wheel.schedule(entry("k", 1_000L));
      TimeSource.freeze(1L, 400L);

      CountDownLatch started = new CountDownLatch(1);
      CountDownLatch finished = new CountDownLatch(1);
      ExecutorService pool = Executors.newSingleThreadExecutor();
      try {
        Future<?> waiter = pool.submit(() -> {
          started.countDown();
          try {
            wheel.awaitNext();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } finally {
            finished.countDown();
          }
        });
        assertThat(started.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(finished.await(1_000L, TimeUnit.MILLISECONDS)).isTrue();
        waiter.get(1, TimeUnit.SECONDS);
      } finally {
        pool.shutdownNow();
        pool.awaitTermination(3, TimeUnit.SECONDS);
      }
    } finally {
      TimeSource.unfreeze();
    }
  }

  /** An earlier schedule wakes an owner sleeping toward a negative monotonic target. */
  @Test
  void anEarlierScheduleWakesTheOwnerWhenTheSleepTargetIsNegative() throws Exception {
    TimeSource.freeze(1L, -20_000L);
    try {
      TimerWheel wheel = new TimerWheel();
      long clock = TimeSource.monotonicMillis();
      assertThat(clock).isNegative();
      wheel.schedule(entry("far", clock + 5_000L));

      CountDownLatch started = new CountDownLatch(1);
      CountDownLatch finished = new CountDownLatch(1);
      AtomicReference<Thread> waiterRef = new AtomicReference<>();
      ExecutorService pool = Executors.newSingleThreadExecutor();
      try {
        Future<?> waiter = pool.submit(() -> {
          waiterRef.set(Thread.currentThread());
          started.countDown();
          try {
            wheel.awaitNext();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } finally {
            finished.countDown();
          }
        });
        assertThat(started.await(3, TimeUnit.SECONDS)).isTrue();
        Await.until(() -> {
          Thread thread = waiterRef.get();
          return thread != null && thread.getState() == Thread.State.TIMED_WAITING;
        });

        wheel.schedule(entry("near", clock));
        assertThat(finished.await(1_000L, TimeUnit.MILLISECONDS)).isTrue();
        waiter.get(1, TimeUnit.SECONDS);
      } finally {
        pool.shutdownNow();
        pool.awaitTermination(3, TimeUnit.SECONDS);
      }
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  void aDeadlineInsideTheCurrentCoarseSpanIsNotPlacedInTheCurrentSlot() {
    TimeSource.freeze(1L, 0L);
    try {
      TimerWheel wheel = new TimerWheel();
      wheel.advance(65L);
      HE node = entry("far", 4_160L);
      wheel.schedule(node);

      wheel.advance(66L);
      assertThat(wheel.pollDetached())
        .as("a deadline inside the current coarse span must not fire on the next tick")
        .isNull();
      wheel.advance(4_159L);
      assertThat(wheel.pollDetached()).isNull();
      wheel.advance(4_160L);
      assertThat(wheel.pollDetached()).isSameAs(node);
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  void deschedulingTheOnlyEntryLeavesNoStaleBucketWakeup() {
    TimeSource.freeze(1L, 0L);
    try {
      TimerWheel wheel = new TimerWheel();
      HE node = entry("k", 10_000L);
      wheel.schedule(node);
      wheel.deschedule(node);

      assertThat(wheel.scheduledCount()).isZero();
      wheel.advance(10_000L);
      assertThat(wheel.pollDetached()).isNull();
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  void rescheduleMovesTheDeadlineAndDescheduleCancelsIt() {
    TimeSource.freeze(1L, 0L);
    try {
      TimerWheel wheel = new TimerWheel();
      HE moved = entry("moved", 100L);
      HE cancelled = entry("cancelled", 100L);
      wheel.schedule(moved);
      wheel.schedule(cancelled);
      assertThat(wheel.scheduledCount()).isEqualTo(2);

      moved.nextCheckAt = 200L;
      wheel.reschedule(moved);
      wheel.deschedule(cancelled);
      assertThat(wheel.scheduledCount()).isEqualTo(1);

      wheel.advance(100L);
      assertThat(wheel.pollDetached()).isNull();

      wheel.advance(200L);
      assertThat(wheel.pollDetached()).isSameAs(moved);
      assertThat(wheel.pollDetached()).isNull();
      assertThat(wheel.scheduledCount()).isZero();
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  void aDetachedEntryIsHandedOverExactlyOnce() {
    TimeSource.freeze(1L, 0L);
    try {
      TimerWheel wheel = new TimerWheel();
      HE node = entry("k", 10L);
      wheel.schedule(node);

      wheel.advance(10L);
      assertThat(wheel.pollDetached()).isSameAs(node);
      assertThat(wheel.pollDetached()).isNull();

      node.wheelState = TimerWheel.UNSCHEDULED;
      node.nextCheckAt = 20L;
      wheel.reschedule(node);
      wheel.advance(20L);
      assertThat(wheel.pollDetached()).isSameAs(node);
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  void aRescheduleOfADetachedEntryIsDeferredToTheOwner() {
    TimeSource.freeze(1L, 0L);
    try {
      TimerWheel wheel = new TimerWheel();
      HE node = entry("k", 10L);
      wheel.schedule(node);

      wheel.advance(10L);
      node.nextCheckAt = 50L;
      wheel.reschedule(node);

      HE detached = wheel.pollDetached();
      assertThat(detached).isSameAs(node);
      assertThat(node.wheelState).isEqualTo(TimerWheel.DETACHED);

      node.wheelState = TimerWheel.UNSCHEDULED;
      node.nextCheckAt = 50L;
      wheel.reschedule(node);

      wheel.advance(49L);
      assertThat(wheel.pollDetached()).isNull();
      wheel.advance(50L);
      assertThat(wheel.pollDetached()).isSameAs(node);
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  void anUndrainedBatchWakesTheOwnerImmediately() {
    TimeSource.freeze(1L, 0L);
    try {
      TimerWheel wheel = new TimerWheel();
      wheel.schedule(entry("k", 10L));
      wheel.advance(10L);

      // An undrained batch is already due: the owner next wait returns without sleeping.
      ExecutorService waiter = Executors.newSingleThreadExecutor();
      try {
        Future<?> returned = waiter.submit(() -> {
          wheel.awaitNext();
          return null;
        });
        returned.get(2, TimeUnit.SECONDS);
      } catch (Exception e) {
        throw new AssertionError("awaitNext must return immediately with an undrained batch", e);
      } finally {
        waiter.shutdownNow();
      }
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  void anUnfinishedBatchStaysAheadOfTheNextAdvancesEntries() {
    TimeSource.freeze(1L, 0L);
    try {
      TimerWheel wheel = new TimerWheel();
      HE first = entry("first", 10L);
      HE second = entry("second", 20L);
      wheel.schedule(first);
      wheel.advance(10L);

      wheel.schedule(second);
      wheel.advance(20L);

      assertThat(wheel.pollDetached()).isSameAs(first);
      assertThat(wheel.pollDetached()).isSameAs(second);
      assertThat(wheel.pollDetached()).isNull();
    } finally {
      TimeSource.unfreeze();
    }
  }
}
