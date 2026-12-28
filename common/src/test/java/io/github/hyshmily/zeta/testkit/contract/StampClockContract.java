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
package io.github.hyshmily.zeta.testkit.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.clock.StampClock;
import org.junit.jupiter.api.Test;

/** Reusable contract tests for {@link StampClock} implementations. */
public interface StampClockContract {
  long DEFAULT_DRIFT_MS = 60_000L;

  /** Creates a fresh clock for {@code nodeId} with the supplied forward-drift bound. */
  StampClock createClock(long nodeId, long maxForwardDriftMs);

  @Test
  default void nextStampIsStrictlyMonotonic() {
    StampClock clock = createClock(1L, DEFAULT_DRIFT_MS);
    long previous = 0L;
    for (int i = 0; i < 1_000; i++) {
      long current = clock.nextStamp();
      assertThat(current).isPositive().isGreaterThan(previous);
      previous = current;
    }
  }

  @Test
  default void nextStampsReservesContiguousBlock() {
    StampClock clock = createClock(1L, DEFAULT_DRIFT_MS);
    long before = clock.nextStamp();
    int count = 16;
    long base = clock.nextStamps(count);
    long after = clock.nextStamp();
    assertThat(base).isPositive().isGreaterThan(before);
    assertThat(base + count - 1L).isPositive();
    assertThat(after).isGreaterThanOrEqualTo(base + count);
  }

  @Test
  default void observeRejectsForwardDriftAndInvalidStamps() {
    StampClock clock = createClock(1L, DEFAULT_DRIFT_MS);
    long before = clock.nextStamp();
    long farFutureMs = StampClock.timestampOf(before) + DEFAULT_DRIFT_MS + 3_600_000L;
    long farFutureStamp =
      ((farFutureMs - StampClock.EPOCH) << StampClock.TIMESTAMP_SHIFT) | (7L << StampClock.SEQUENCE_BITS_FOR_RANGE);

    assertThat(clock.observe(0L)).isFalse();
    assertThat(clock.observe(-1L)).isFalse();
    assertThat(clock.observe(Long.MAX_VALUE)).isFalse();
    assertThat(clock.observe(farFutureStamp)).isFalse();
    assertThat(StampClock.timestampOf(clock.nextStamp())).isLessThan(farFutureMs);
  }

  @Test
  default void reassignNodeIdIsolatesNodeBitsAndPreservesMonotonicity() {
    StampClock clock = createClock(1L, DEFAULT_DRIFT_MS);
    long before = clock.nextStamp();
    try {
      clock.reassignNodeId(2L);
    } catch (UnsupportedOperationException unsupported) {
      assumeTrue(false, "clock has a fixed node id");
      return;
    }
    long after = clock.nextStamp();
    long nodeBits = (after >>> StampClock.SEQUENCE_BITS_FOR_RANGE) & NodeIdentity.MAX_NODE_ID;
    assertThat(after).isGreaterThan(before);
    assertThat(nodeBits).isEqualTo(2L);
  }
}
