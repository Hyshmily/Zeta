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
package io.github.hyshmily.zeta.util.clock;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tag;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.LongRange;

/**
 * Property-based monotonicity, range contiguity, node-identity preservation, and forward-drift
 * invariants for {@link MonotonicStampClock}.
 */
@Tag("unit")
class MonotonicStampClockPropertiesTest {

  private static final long BASE_EPOCH_MS = StampClock.EPOCH + 1_000_000L;

  @Property(tries = 200)
  void arbitraryOperationSequenceIsStrictlyMonotoneAndPreservesNodeId(
    @ForAll @LongRange(min = 0L, max = 1023L) long nodeId,
    @ForAll @LongRange(min = 0L, max = 60_000L) long maxForwardDriftMs,
    @ForAll("stepList") List<Step> steps
  ) {
    AtomicLong wallMs = new AtomicLong(BASE_EPOCH_MS);
    MonotonicStampClock clock = new MonotonicStampClock(nodeId, maxForwardDriftMs, wallMs::get);
    long high = 0L;

    for (Step step : steps) {
      switch (step.kind()) {
        case NEXT -> {
          long stamp = clock.nextStamp();
          assertThat(stamp).isPositive().isGreaterThan(high);
          assertThat(nodeIdOf(stamp)).isEqualTo(nodeId);
          high = stamp;
        }
        case RANGE -> {
          long base = clock.nextStamps(step.count());
          long top = base + (step.count() - 1L);
          assertThat(base).isPositive().isGreaterThan(high);
          assertThat(top).isGreaterThanOrEqualTo(base);
          assertThat(nodeIdOf(base)).isEqualTo(nodeId);
          assertThat(nodeIdOf(top)).isEqualTo(nodeId);
          high = top;
        }
        case TICK -> wallMs.addAndGet(step.deltaMs());
        case OBSERVE_IN_BOUND -> {
          long peerTs =
            wallMs.get() + (maxForwardDriftMs == 0L ? 0L : Math.floorMod(step.deltaMs(), maxForwardDriftMs + 1L));
          long peerStamp = stampAt(peerTs, (nodeId + 1L) & 0x3FFL, step.seq());
          assertThat(clock.observe(peerStamp)).isTrue();
          high = Math.max(high, peerStamp);
        }
        case OBSERVE_OVER_DRIFT -> {
          long peerTs = wallMs.get() + maxForwardDriftMs + 1L + Math.abs(step.deltaMs());
          long peerStamp = stampAt(peerTs, (nodeId + 1L) & 0x3FFL, step.seq());
          boolean accepted = clock.observe(peerStamp);
          assertThat(accepted).isEqualTo(peerStamp <= high);
          if (high > 0L) {
            assertThat(clock.observe(high)).isTrue();
          }
        }
      }
      if (high > 0L) {
        assertThat(clock.observe(high)).isTrue();
      }
    }
  }

  @Property(tries = 150)
  void observeRejectsNonPositiveAndSentinelWithoutMovingFloor(
    @ForAll @LongRange(min = 0L, max = 1023L) long nodeId,
    @ForAll("invalidStamp") long badStamp
  ) {
    AtomicLong wallMs = new AtomicLong(BASE_EPOCH_MS);
    MonotonicStampClock clock = new MonotonicStampClock(nodeId, 5_000L, wallMs::get);
    long initial = clock.nextStamp();

    assertThat(clock.observe(badStamp)).isFalse();
    assertThat(clock.nextStamp()).isGreaterThan(initial);
  }

  @Property(tries = 150)
  void nextStampsAllocatesStrictlyContiguousBlock(
    @ForAll @LongRange(min = 0L, max = 1023L) long nodeId,
    @ForAll @IntRange(min = 1, max = StampClock.MAX_ATOMIC_RANGE) int count
  ) {
    AtomicLong wallMs = new AtomicLong(BASE_EPOCH_MS);
    MonotonicStampClock clock = new MonotonicStampClock(nodeId, 5_000L, wallMs::get);
    long first = clock.nextStamp();

    long base = clock.nextStamps(count);
    long after = clock.nextStamp();

    assertThat(base).isGreaterThan(first);
    assertThat(after).isGreaterThan(base + count - 1L);
    assertThat(nodeIdOf(base)).isEqualTo(nodeId);
    assertThat(nodeIdOf(after)).isEqualTo(nodeId);
  }

  private static long stampAt(long epochMs, long nodeId, int seq) {
    return (
      ((epochMs - StampClock.EPOCH) << StampClock.TIMESTAMP_SHIFT) |
      (nodeId << StampClock.SEQUENCE_BITS_FOR_RANGE) |
      seq
    );
  }

  private static long nodeIdOf(long stamp) {
    return (stamp >>> StampClock.SEQUENCE_BITS_FOR_RANGE) & 0x3FFL;
  }

  private enum Kind {
    NEXT,
    RANGE,
    TICK,
    OBSERVE_IN_BOUND,
    OBSERVE_OVER_DRIFT,
  }

  private record Step(Kind kind, int count, long deltaMs, int seq) {}

  @Provide
  Arbitrary<Step> step() {
    return Combinators.combine(
      Arbitraries.of(Kind.values()),
      Arbitraries.integers().between(1, 64),
      Arbitraries.longs().between(-5_000L, 5_000L),
      Arbitraries.integers().between(0, 4095)
    ).as(Step::new);
  }

  @Provide
  Arbitrary<List<Step>> stepList() {
    return step().list().ofMinSize(1).ofMaxSize(64);
  }

  @Provide
  Arbitrary<Long> invalidStamp() {
    return Arbitraries.oneOf(Arbitraries.longs().between(Long.MIN_VALUE, 0L), Arbitraries.just(Long.MAX_VALUE));
  }
}
