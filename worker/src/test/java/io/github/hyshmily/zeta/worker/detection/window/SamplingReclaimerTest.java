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
package io.github.hyshmily.zeta.worker.detection.window;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Admission, reclaim and the saturation verdict are one locked pass over a softly capped map. */
@ZetaContractTest
class SamplingReclaimerTest {

  private static SamplingReclaimer<Long> twoEntryReclaimer(ConcurrentHashMap<String, Long> map) {
    return new SamplingReclaimer<>(map, 2, 2);
  }

  @Test
  void belowCapAdmitsWithoutSampling() {
    ConcurrentHashMap<String, Long> map = new ConcurrentHashMap<>();
    map.put("resident", 1L);
    SamplingReclaimer<Long> reclaimer = new SamplingReclaimer<>(map, 32, 2);
    AtomicInteger calls = new AtomicInteger();

    assertThat(
      reclaimer.tryAdmit("new", 0L, (entry, slice) -> {
        calls.incrementAndGet();
        return false;
      })
    ).isTrue();
    assertThat(calls).hasValue(0);
  }

  @Test
  void atCapReclaimsEveryIdleEntryInOnePass() {
    ConcurrentHashMap<String, Long> map = new ConcurrentHashMap<>();
    map.put("idle-a", 0L);
    map.put("idle-b", 0L);
    map.put("live", 1L);
    SamplingReclaimer<Long> reclaimer = new SamplingReclaimer<>(map, 32, 3);

    assertThat(
      reclaimer.tryAdmit(
        "new",
        0L,
        (entry, slice) -> entry.getValue() == 0L && map.remove(entry.getKey(), entry.getValue())
      )
    ).isTrue();
    assertThat(map).containsOnlyKeys("live");
    assertThat(reclaimer.capacityEvictions()).isEqualTo(2);
  }

  @Test
  void aPassThatFindsNothingIdleOpensTheSaturationWindowAndRefusesItsOwnKey(VirtualClock clock) {
    ConcurrentHashMap<String, Long> map = new ConcurrentHashMap<>();
    map.put("live", 1L);
    SamplingReclaimer<Long> reclaimer = new SamplingReclaimer<>(map, 32, 1);
    AtomicInteger calls = new AtomicInteger();
    SamplingReclaimer.IdleEvictor<Long> predicate = (entry, slice) -> {
      calls.incrementAndGet();
      return false;
    };

    assertThat(reclaimer.tryAdmit("new", 0L, predicate))
      .as("the pass's own admission is the overshoot the cap exists to stop")
      .isFalse();
    assertThat(calls).hasValue(1);
    assertThat(reclaimer.consumeReliefRequest())
      .as("a pass that found nothing idle arms the accelerated sweep")
      .isTrue();
    assertThat(reclaimer.tryAdmit("next", 0L, predicate))
      .as("the saturation window rejects the arrival behind the pass without sampling")
      .isFalse();
    assertThat(calls).hasValue(1);
    assertThat(reclaimer.rejectedNewKeys()).isEqualTo(2);

    clock.advanceMono(Duration.ofMillis(60));
    assertThat(
      reclaimer.tryAdmit("later", 0L, (entry, slice) -> {
        calls.incrementAndGet();
        return map.remove(entry.getKey(), entry.getValue());
      })
    )
      .as("the window expired and the pass reclaimed the resident")
      .isTrue();
    assertThat(calls).hasValue(2);
    assertThat(reclaimer.capacityEvictions()).isEqualTo(1);
  }

  /**
   * The monotonic clock can sit below zero, so a saturation deadline that lands exactly on zero is
   * a real instant, not the inactive sentinel. The next arrival at the cap must still be suppressed.
   */
  @Test
  void aSaturationDeadlineAtZeroStillSuppressesAdmissions() {
    ConcurrentHashMap<String, Long> map = new ConcurrentHashMap<>();
    map.put("live", 1L);
    SamplingReclaimer<Long> reclaimer = new SamplingReclaimer<>(map, 2, 1);
    TimeSource.freeze(1L, -50L);
    try {
      AtomicInteger calls = new AtomicInteger();
      SamplingReclaimer.IdleEvictor<Long> predicate = (entry, slice) -> {
        calls.incrementAndGet();
        return false;
      };
      assertThat(reclaimer.tryAdmit("first", 0L, predicate))
        .as("the pass opens a saturation window ending at monotonic zero")
        .isFalse();
      assertThat(calls).hasValue(1);
      assertThat(reclaimer.tryAdmit("next", 0L, predicate)).isFalse();
      assertThat(calls.get()).as("the zero deadline is a real saturation instant").isOne();
    } finally {
      TimeSource.unfreeze();
    }
  }

  /**
   * The cap refuses every admission once a pass finds nothing idle: the pass's own key, and every
   * arrival behind it while the window is open. That is the bound — the table cannot grow while it is
   * full, and a refusal costs one walk rather than one entry.
   */
  @Test
  void everyAdmissionAtTheCapIsRefusedAfterAPassFindsNothingIdle(VirtualClock clock) {
    ConcurrentHashMap<String, Long> map = new ConcurrentHashMap<>();
    for (int i = 0; i < 10; i++) {
      map.put("k" + i, 1L);
    }
    SamplingReclaimer<Long> reclaimer = new SamplingReclaimer<>(map, 32, 10);
    AtomicInteger samples = new AtomicInteger();
    SamplingReclaimer.IdleEvictor<Long> predicate = (entry, slice) -> {
      samples.incrementAndGet();
      return false;
    };

    assertThat(reclaimer.tryAdmit("first", 0L, predicate)).isFalse();
    for (int i = 0; i < 32; i++) {
      assertThat(reclaimer.tryAdmit("next-" + i, 0L, predicate)).isFalse();
    }
    assertThat(samples).as("one walk over the table, then the window suppresses the rest").hasValue(10);
    assertThat(reclaimer.rejectedNewKeys()).isEqualTo(33);
  }

  /**
   * The predicate runs under the sample lock, so a holder parked inside it is a deterministic
   * concurrent admission. It must be refused: the table is at the cap at this instant, and a running
   * pass that may reclaim nothing is not evidence that room exists.
   */
  @Test
  void aContendedPassRejectsInsteadOfAdmitting() throws Exception {
    ConcurrentHashMap<String, Long> map = new ConcurrentHashMap<>();
    map.put("resident", 1L);
    SamplingReclaimer<Long> reclaimer = new SamplingReclaimer<>(map, 32, 1);

    CountDownLatch insidePass = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      Future<?> holder = pool.submit(() ->
        reclaimer.tryAdmit("holder", 0L, (entry, slice) -> {
          insidePass.countDown();
          await(release);
          return false;
        })
      );
      try {
        assertThat(insidePass.await(3, TimeUnit.SECONDS)).isTrue();
        AtomicInteger calls = new AtomicInteger();
        assertThat(
          reclaimer.tryAdmit("new", 0L, (entry, slice) -> {
            calls.incrementAndGet();
            return false;
          })
        ).isFalse();
        assertThat(calls).hasValue(0);
        assertThat(reclaimer.rejectedNewKeys()).isEqualTo(1);
      } finally {
        release.countDown();
        holder.get(3, TimeUnit.SECONDS);
      }
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(3, TimeUnit.SECONDS);
    }
  }

  /**
   * A pass that reclaimed a seat can still leave the table at the cap when concurrent admissions fill
   * it during the walk. The relief scan must stay armed.
   */
  @Test
  void aPassThatStillLeavesTheTableAtTheCapArmsRelief() {
    ConcurrentHashMap<String, Long> map = new ConcurrentHashMap<>();
    for (int i = 0; i < 17; i++) {
      map.put("k" + i, 1L);
    }
    SamplingReclaimer<Long> reclaimer = new SamplingReclaimer<>(map, 2, 10);
    boolean[] added = { false };

    assertThat(
      reclaimer.tryAdmit("new", 0L, (entry, slice) -> {
        if (!added[0]) {
          added[0] = true;
          map.put("added-a", 1L);
          map.put("added-b", 1L);
          map.put("added-c", 1L);
        }
        return map.remove(entry.getKey(), entry.getValue());
      })
    ).isTrue();

    assertThat(reclaimer.capacityEvictions()).isPositive();
    assertThat(reclaimer.consumeReliefRequest()).as("the table is still at the cap").isTrue();
  }

  /**
   * The saturation verdict is taken against the map as it is after the walk: the periodic sweep does
   * not take the sample lock, so it can remove entries while a pass samples the survivors. Rejecting
   * then opens a 50 ms window on a table that is no longer at the cap.
   */
  @Test
  void aPassThatFindsNothingIdleDoesNotSaturateAfterAConcurrentSweepFreedSeats() {
    ConcurrentHashMap<String, Long> map = new ConcurrentHashMap<>();
    map.put("a", 1L);
    map.put("b", 1L);
    SamplingReclaimer<Long> reclaimer = new SamplingReclaimer<>(map, 32, 2);
    AtomicInteger calls = new AtomicInteger();
    List<String> walked = new ArrayList<>();

    assertThat(
      reclaimer.tryAdmit("new", 0L, (entry, slice) -> {
        calls.incrementAndGet();
        walked.add(entry.getKey());
        // The periodic sweep removed one entry between the cap check and this pass.
        map.remove("b");
        return false;
      })
    ).isTrue();

    // Two samples, but neither is a rescan: the second is the removed "b" the hand was already
    // holding when the sweep dropped it from the table.
    assertThat(calls).hasValue(2);
    assertThat(walked).containsExactlyInAnyOrder("a", "b");
    assertThat(reclaimer.rejectedNewKeys()).isZero();
    assertThat(reclaimer.consumeReliefRequest()).as("the table is below the cap again").isFalse();

    AtomicInteger nextPass = new AtomicInteger();
    assertThat(
      reclaimer.tryAdmit("next", 0L, (entry, slice) -> {
        nextPass.incrementAndGet();
        return false;
      })
    ).isTrue();
    assertThat(nextPass).as("no window is open, but the size check admits without sampling").hasValue(0);
  }

  /**
   * The periodic sweep clears the hand while a pass holds the sample lock; the pass keeps walking
   * its local iterator instead of restarting at the head and skipping the tail.
   */
  @Test
  void releaseHandDoesNotRestartAnInProgressWalk() {
    ConcurrentHashMap<String, Long> map = new ConcurrentHashMap<>();
    map.put("a", 1L);
    map.put("b", 1L);
    map.put("c", 1L);
    map.put("d", 1L);
    SamplingReclaimer<Long> reclaimer = new SamplingReclaimer<>(map, 32, 2);
    List<String> walked = new ArrayList<>();
    AtomicBoolean first = new AtomicBoolean(true);
    assertThat(
      reclaimer.tryAdmit("new", 0L, (entry, slice) -> {
        walked.add(entry.getKey());
        if (first.compareAndSet(true, false)) {
          reclaimer.releaseHand();
        }
        return false;
      })
    )
      .as("the pass finds nothing idle and refuses its own key")
      .isFalse();

    assertThat(walked)
      .as("the walk keeps its local hand after the sweep clears the field")
      .containsExactlyInAnyOrder("a", "b", "c", "d");
  }

  /**
   * A pass that consumed the iterator's last entry leaves an exhausted hand. The next pass must
   * rebuild it at the head instead of treating the tail as an empty table.
   */
  @Test
  void aPassThatEndedAtTheTailRestartsAtTheHead() {
    ConcurrentHashMap<String, Long> map = new ConcurrentHashMap<>();
    map.put("a", 1L);
    map.put("b", 2L);
    SamplingReclaimer<Long> reclaimer = twoEntryReclaimer(map);

    List<String> first = new ArrayList<>();
    assertThat(
      reclaimer.tryAdmit("new", 0L, (entry, slice) -> {
        first.add(entry.getKey());
        if (!"a".equals(entry.getKey())) {
          return false;
        }
        map.remove(entry.getKey());
        return true;
      })
    ).isTrue();
    assertThat(first).as("the pass walked to the tail of the table").containsExactlyInAnyOrder("a", "b");

    map.put("a", 1L);
    List<String> second = new ArrayList<>();
    assertThat(
      reclaimer.tryAdmit("new", 0L, (entry, slice) -> {
        second.add(entry.getKey());
        map.remove(entry.getKey());
        return true;
      })
    ).isTrue();
    assertThat(second).as("the rebuilt hand covers the table again").containsExactlyInAnyOrder("a", "b");
  }

  /**
   * A resumed pass can run off the tail of a table that shrank under it. It wraps to the head once
   * and stops: restarting the iterator once per remaining step would hand the same survivor to the
   * evictor again and again, holding the sampler lock against every concurrent arrival while it did.
   */
  @Test
  void aResumedPassThatRunsOffTheTailWrapsOnlyOnce(VirtualClock clock) {
    ConcurrentHashMap<String, Long> map = new ConcurrentHashMap<>();
    for (int i = 0; i < 8; i++) {
      map.put("k" + i, 1L);
    }
    SamplingReclaimer<Long> reclaimer = new SamplingReclaimer<>(map, 6, 8);

    // The first pass walks six of the eight entries and leaves the hand at the seventh.
    assertThat(reclaimer.tryAdmit("first", 0L, (entry, slice) -> false)).isFalse();
    assertThat(map).hasSize(8);
    // Let the 50 ms window the empty pass opened expire.
    clock.advanceMono(Duration.ofMillis(60));

    AtomicInteger calls = new AtomicInteger();
    boolean[] swept = { false };
    String[] survivor = new String[1];
    assertThat(
      reclaimer.tryAdmit("second", 0L, (entry, slice) -> {
        calls.incrementAndGet();
        if (!swept[0]) {
          swept[0] = true;
          // The periodic sweep freed every seat but the one this pass is looking at.
          survivor[0] = entry.getKey();
          map.keySet().retainAll(Set.of(survivor[0]));
        }
        return false;
      })
    ).isTrue();

    assertThat(calls)
      .as("two samples to the tail, one survivor after the wrap, and no rescan of that survivor")
      .hasValue(3);
    assertThat(map).containsOnlyKeys(survivor[0]);
  }

  /**
   * The cap check before the lock is a hint: a pass that just finished, or the periodic sweep, can
   * free the seats between that check and the lock. The walk must re-read the size under the lock
   * instead of sampling a table that is already below the cap — it would evict entries nobody needs
   * to lose, count them as capacity evictions and hold the lock against every concurrent arrival.
   */
  @Test
  void aStaleCapCheckIsRecheckedUnderTheLock() {
    ConcurrentHashMap<String, Long> map = new ConcurrentHashMap<>() {
      private final AtomicInteger reads = new AtomicInteger();

      @Override
      public long mappingCount() {
        long actual = super.mappingCount();
        // The cap check sees the table as it was before the sweep; the lock-time check sees it now.
        return reads.getAndIncrement() == 0 ? Math.max(actual, 2L) : actual;
      }
    };
    map.put("only", 1L);
    SamplingReclaimer<Long> reclaimer = new SamplingReclaimer<>(map, 32, 2);
    AtomicInteger calls = new AtomicInteger();

    assertThat(
      reclaimer.tryAdmit("new", 0L, (entry, slice) -> {
        calls.incrementAndGet();
        return false;
      })
    ).isTrue();

    assertThat(calls).as("the seat was free by the time the lock was held").hasValue(0);
    assertThat(reclaimer.rejectedNewKeys()).isZero();
  }

  @Test
  void onReliefFiresOncePerArmedEdgeOutsideLock() {
    ConcurrentHashMap<String, Long> map = new ConcurrentHashMap<>();
    map.put("live", 1L);
    AtomicInteger calls = new AtomicInteger();
    SamplingReclaimer<Long> reclaimer = new SamplingReclaimer<>(map, 2, 1, calls::incrementAndGet);

    assertThat(reclaimer.tryAdmit("r1", 0L, (entry, slice) -> false)).isFalse();
    assertThat(reclaimer.tryAdmit("r2", 0L, (entry, slice) -> false)).isFalse();
    assertThat(calls).hasValue(1);

    assertThat(reclaimer.consumeReliefRequest()).isTrue();
    assertThat(reclaimer.tryAdmit("r3", 0L, (entry, slice) -> false)).isFalse();
    assertThat(calls).hasValue(2);
  }

  @Test
  void onReliefOnPostReclaimFullPathRunsOutsideLock() {
    ConcurrentHashMap<String, Long> map = new ConcurrentHashMap<>();
    map.put("a", 1L);
    map.put("b", 1L);
    AtomicBoolean lockedInCallback = new AtomicBoolean();
    AtomicInteger calls = new AtomicInteger();
    SamplingReclaimer<Long>[] holder = new SamplingReclaimer[1];
    SamplingReclaimer<Long> reclaimer = new SamplingReclaimer<>(map, 1, 1, () -> {
      calls.incrementAndGet();
      // Confirm callback does not execute while holding the reclaimer lock by re-entering tryAdmit.
      lockedInCallback.set(holder[0].tryAdmit("reenter", 0L, (entry, slice) -> false));
    });
    holder[0] = reclaimer;

    assertThat(
      reclaimer.tryAdmit("new", 0L, (entry, slice) -> {
        map.put("extra", 1L);
        return map.remove(entry.getKey(), entry.getValue());
      })
    ).isTrue();
    assertThat(calls).hasValue(1);
    assertThat(lockedInCallback).isFalse();
  }

  private static void await(CountDownLatch latch) {
    try {
      latch.await(3, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
