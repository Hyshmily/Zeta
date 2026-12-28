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
package io.github.hyshmily.zeta.cache.cachesupport.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.testkit.junit.ZetaConcurrencyTest;
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.concurrent.atomic.AtomicLong;
import org.jetbrains.lincheck.datastructures.IntGen;
import org.jetbrains.lincheck.datastructures.Operation;
import org.jetbrains.lincheck.datastructures.Param;
import org.jetbrains.lincheck.datastructures.StressOptions;
import org.jetbrains.lincheck.datastructures.Validate;
import org.junit.jupiter.api.Test;

/** Verifies {@link EntryLifecycle} tombstone and clear-watermark monotonicity invariants. */
@ZetaConcurrencyTest
public class EntryLifecycleLincheckTest {

  private static final String[] KEYS = { "p:a", "p:b", "q:a" };

  private final Cache<String, CacheEntry> cache = Caffeine.newBuilder().maximumSize(16).build();
  private final EntryLifecycle lifecycle = new EntryLifecycle(cache, new ZetaCacheProperties());
  private final AtomicLong maxClearStamp = new AtomicLong();

  @Operation
  public void recordInvalidation(
    @Param(gen = IntGen.class, conf = "0:2") int keyIndex,
    @Param(gen = IntGen.class, conf = "1:5") int version
  ) {
    lifecycle.recordInvalidation(KEYS[keyIndex], version);
  }

  @Operation
  public void recordClear(@Param(gen = IntGen.class, conf = "1:5") int stamp) {
    if (lifecycle.recordClear(stamp)) {
      maxClearStamp.accumulateAndGet(stamp, Math::max);
    }
  }

  @Operation
  public void recordPrefixClear(@Param(gen = IntGen.class, conf = "1:5") int stamp) {
    lifecycle.recordPrefixClear("p:", stamp);
  }

  @Operation
  public boolean staleCheck(
    @Param(gen = IntGen.class, conf = "0:2") int keyIndex,
    @Param(gen = IntGen.class, conf = "1:5") int version
  ) {
    return lifecycle.staleAgainstInvalidation(KEYS[keyIndex], version);
  }

  @Operation
  public void writeAndDiscard(
    @Param(gen = IntGen.class, conf = "0:2") int keyIndex,
    @Param(gen = IntGen.class, conf = "1:5") int version
  ) {
    String key = KEYS[keyIndex];
    CacheEntry entry = lifecycle.writeValue("v", version, 60_000L, 0L, 10_000L);
    cache.put(key, entry);
    lifecycle.discardIfCleared(key, entry);
  }

  @Validate
  public void validate() {
    assertThat(lifecycle.clearStamp()).isGreaterThanOrEqualTo(maxClearStamp.get());
  }

  @Test
  void watermarksAndTombstonesRemainMonotonic() {
    TimeSource.freeze(10_000L, 10_000L);
    try {
      new StressOptions()
        .actorsBefore(1)
        .threads(3)
        .actorsPerThread(3)
        .actorsAfter(1)
        .iterations(30)
        .invocationsPerIteration(300)
        .check(getClass());
    } finally {
      TimeSource.unfreeze();
    }
  }
}
