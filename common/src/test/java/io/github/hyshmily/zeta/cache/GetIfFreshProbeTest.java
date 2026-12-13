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
package io.github.hyshmily.zeta.cache;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.util.TimeSource;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Pins the contract of {@link HotKeyCache#getIfFresh(String, boolean)}: the loader-free hit probe
 * the annotation read path uses, which must answer exactly what a {@code get} hit would answer and
 * count it the same way — under the caller's own reporting flag.
 */
@DisplayName("the loader-free fresh-hit probe")
class GetIfFreshProbeTest {

  @Test
  @DisplayName("a resident fresh entry is served and counted as one request hit")
  void servesAFreshEntry() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.putLocal("k", "v", 300_000, 30_000);

      assertThat(support.cache.<String>getIfFresh("k", true)).isEqualTo("v");
      assertThat(support.cache.stats().hitCount()).isEqualTo(1);
      assertThat(support.cache.stats().missCount()).isZero();
    }
  }

  @Test
  @DisplayName("an absent key answers null without touching the request counters")
  void absentKeyAnswersNull() {
    try (StampTestSupport support = new StampTestSupport()) {
      assertThat(support.cache.<Object>getIfFresh("k", true)).isNull();
      assertThat(support.cache.stats().hitCount()).isZero();
      assertThat(support.cache.stats().missCount()).isZero();
    }
  }

  @Test
  @DisplayName("a soft-expired entry answers null so the caller reaches the stale-serving read")
  void softExpiredEntryAnswersNull() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.putLocal("k", "v", 300_000, 1_000);
      try {
        TimeSource.setTimeOffsetForTest(0L, 60_000L);

        assertThat(support.cache.<Object>getIfFresh("k", true)).isNull();
        assertThat(support.cache.stats().hitCount()).isZero();
      } finally {
        TimeSource.setTimeOffsetForTest(0L, 0L);
      }
    }
  }

  @Test
  @DisplayName("a hard-expired entry answers null and is evicted")
  void hardExpiredEntryAnswersNull() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.putLocal("k", "v", 1_000, -1);
      try {
        TimeSource.setTimeOffsetForTest(0L, 60_000L);

        assertThat(support.cache.<Object>getIfFresh("k", true)).isNull();
        assertThat(support.cache.<Object>peek("k")).isNull();
        assertThat(support.cache.stats().hitCount()).isZero();
      } finally {
        TimeSource.setTimeOffsetForTest(0L, 0L);
      }
    }
  }
}
