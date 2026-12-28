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

import io.github.hyshmily.zeta.testkit.junit.ZetaConcurrencyTest;
import org.jetbrains.lincheck.datastructures.IntGen;
import org.jetbrains.lincheck.datastructures.ModelCheckingOptions;
import org.jetbrains.lincheck.datastructures.Operation;
import org.jetbrains.lincheck.datastructures.Param;
import org.junit.jupiter.api.Test;

/**
 * Verifies linearizability of {@link MonotonicStampClock} allocation and observation under a fixed
 * wall-clock supplier.
 */
@ZetaConcurrencyTest
public class MonotonicStampClockLincheckTest {

  private static final long BASE_OFFSET_MS = 10_000L;
  private static final long BASE_EPOCH_MS = StampClock.EPOCH + BASE_OFFSET_MS;
  private static final long PEER_NODE_BITS = 2L << StampClock.SEQUENCE_BITS_FOR_RANGE;

  private final MonotonicStampClock clock = new MonotonicStampClock(
    1L,
    MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS,
    () -> BASE_EPOCH_MS
  );

  @Operation
  public long nextStamp() {
    return clock.nextStamp();
  }

  @Operation
  public long nextStamps(@Param(gen = IntGen.class, conf = "1:4") int count) {
    return clock.nextStamps(count);
  }

  @Operation
  public boolean observe(@Param(gen = IntGen.class, conf = "0:5") int code) {
    return clock.observe(peerStamp(code));
  }

  private static long peerStamp(int code) {
    if (code == 0) {
      return 0L;
    }
    if (code == 5) {
      return Long.MAX_VALUE;
    }
    return ((BASE_OFFSET_MS + code) << StampClock.TIMESTAMP_SHIFT) | PEER_NODE_BITS;
  }

  @Test
  void linearizability() {
    new ModelCheckingOptions()
      .actorsBefore(1)
      .threads(2)
      .actorsPerThread(2)
      .actorsAfter(1)
      .iterations(40)
      .invocationsPerIteration(1_000)
      .check(getClass());
  }
}
