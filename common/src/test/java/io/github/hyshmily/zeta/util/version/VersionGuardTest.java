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
package io.github.hyshmily.zeta.util.version;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.DecisionStamp;
import io.github.hyshmily.zeta.testkit.junit.ZetaLocks;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

/** Unit contracts for {@link VersionGuard} decision and data-version comparisons. */
@ZetaUnitTest
@ResourceLock(ZetaLocks.VERSION_GUARD)
class VersionGuardTest {

  @Test
  void shouldSkipForWorkerHandlesNullResidentAndIncomparableNodes() {
    DecisionStamp incoming = DecisionStamp.hot(5L, "w1", 10L);

    assertThat(VersionGuard.shouldSkipForWorker(null, incoming)).isFalse();
    assertThat(VersionGuard.shouldSkipForWorker(DecisionStamp.hot(99L, null, 99L), incoming)).isFalse();
    assertThat(VersionGuard.shouldSkipForWorker(DecisionStamp.hot(99L, "  ", 99L), incoming)).isFalse();
    assertThat(
      VersionGuard.shouldSkipForWorker(DecisionStamp.hot(99L, "w1", 99L), DecisionStamp.hot(1L, null, 1L))
    ).isFalse();
    assertThat(VersionGuard.shouldSkipForWorker(DecisionStamp.hot(99L, "w2", 99L), incoming)).isFalse();
  }

  @Test
  void shouldSkipForWorkerComparesEpochAndVersionWithinSameNode() {
    long skipsBefore = VersionGuard.epochRegressSkips();
    DecisionStamp resident = DecisionStamp.hot(10L, "w1", 5L);

    assertThat(VersionGuard.shouldSkipForWorker(resident, DecisionStamp.hot(1L, "w1", 6L))).isFalse();
    assertThat(VersionGuard.epochRegressSkips()).isEqualTo(skipsBefore);

    assertThat(VersionGuard.shouldSkipForWorker(resident, DecisionStamp.hot(99L, "w1", 4L))).isTrue();
    assertThat(VersionGuard.epochRegressSkips()).isEqualTo(skipsBefore + 1L);

    assertThat(VersionGuard.shouldSkipForWorker(resident, DecisionStamp.hot(9L, "w1", 5L))).isTrue();
    assertThat(VersionGuard.shouldSkipForWorker(resident, DecisionStamp.hot(10L, "w1", 5L))).isTrue();
    assertThat(VersionGuard.shouldSkipForWorker(resident, DecisionStamp.hot(11L, "w1", 5L))).isFalse();
    assertThat(VersionGuard.epochRegressSkips()).isEqualTo(skipsBefore + 1L);
  }

  @Test
  void valueWriteAndRemovalGuardsHandleNullUnknownAndEqualStamps() {
    CacheEntry zero = CacheEntry.create("v", 0L, 1_000L, 2_000L, 0L, Long.MAX_VALUE);
    CacheEntry entry = CacheEntry.create("v", 10L, 1_000L, 2_000L, 0L, Long.MAX_VALUE);

    assertThat(VersionGuard.shouldSkipValueWrite(null, 1L)).isFalse();
    assertThat(VersionGuard.shouldSkipRemoval(null, 1L)).isFalse();

    assertThat(VersionGuard.shouldSkipValueWrite(zero, 1L)).isFalse();
    assertThat(VersionGuard.shouldSkipRemoval(zero, 1L)).isFalse();

    assertThat(VersionGuard.shouldSkipValueWrite(entry, 11L)).isFalse();
    assertThat(VersionGuard.shouldSkipValueWrite(entry, 10L)).isTrue();
    assertThat(VersionGuard.shouldSkipValueWrite(entry, 9L)).isTrue();

    assertThat(VersionGuard.shouldSkipRemoval(entry, 11L)).isFalse();
    assertThat(VersionGuard.shouldSkipRemoval(entry, 10L)).isFalse();
    assertThat(VersionGuard.shouldSkipRemoval(entry, 9L)).isTrue();
  }
}
