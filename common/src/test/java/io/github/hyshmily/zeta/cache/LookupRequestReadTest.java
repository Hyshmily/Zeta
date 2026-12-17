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
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Pins the contract of {@link HotKeyCache#lookup(String, boolean)} and
 * {@link HotKeyCache#lookupAll(List, boolean)}: the cache-only request read counts fresh served
 * hits and misses like {@code get}, never loads, refreshes, warms, or coalesces, treats
 * soft-expired entries as misses without evicting them, and evicts hard-expired ones.
 */
@DisplayName("the cache-only request read (lookup)")
class LookupRequestReadTest {

  @Test
  @DisplayName("a fresh resident is served and counted as one hit; an absent key counts one miss")
  void servesFreshAndCountsMiss() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.putLocal("k", "v", 300_000, 30_000);
      clearInvocations(support.singleFlight);

      assertThat(support.cache.<String>lookup("k", true)).isEqualTo("v");
      assertThat(support.cache.stats().hitCount()).isEqualTo(1);
      assertThat(support.cache.stats().missCount()).isZero();

      assertThat(support.cache.<Object>lookup("absent", true)).isNull();
      assertThat(support.cache.stats().hitCount()).isEqualTo(1);
      assertThat(support.cache.stats().missCount()).isEqualTo(1);
      verifyNoInteractions(support.singleFlight);
    }
  }

  @Test
  @DisplayName("a soft-expired entry is a miss, stays resident, and arms no refresh")
  void softExpiredIsAMissWithoutEvictionOrRefresh() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.putLocal("k", "v", 300_000, 1_000);
      clearInvocations(support.singleFlight);
      try {
        TimeSource.setTimeOffsetForTest(0L, 60_000L);

        assertThat(support.cache.<Object>lookup("k", true)).isNull();

        assertThat(support.cache.stats().hitCount()).isZero();
        assertThat(support.cache.stats().missCount()).isEqualTo(1);
        assertThat(support.cache.<String>peek("k")).as("soft-expired entry is not evicted").isEqualTo("v");
        assertThat(support.refreshRecords).as("no background refresh is armed").isEmpty();
        verifyNoInteractions(support.singleFlight);
      } finally {
        TimeSource.setTimeOffsetForTest(0L, 0L);
      }
    }
  }

  @Test
  @DisplayName("a hard-expired entry answers null, is evicted, and counts one miss")
  void hardExpiredIsEvictedAndCountsMiss() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.putLocal("k", "v", 1_000, -1);
      clearInvocations(support.singleFlight);
      try {
        TimeSource.setTimeOffsetForTest(0L, 60_000L);

        assertThat(support.cache.<Object>lookup("k", true)).isNull();

        assertThat(support.cache.stats().hitCount()).isZero();
        assertThat(support.cache.stats().missCount()).isEqualTo(1);
        assertThat(support.l1.getIfPresent("k")).as("hard-expired entry is evicted").isNull();
        verifyNoInteractions(support.singleFlight);
      } finally {
        TimeSource.setTimeOffsetForTest(0L, 0L);
      }
    }
  }

  @Test
  @DisplayName("lookupAll counts each key once, keeps insertion order, and treats stale as miss")
  void lookupAllServesFreshAndCountsOneOutcomePerKey() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.putLocal("fresh-b", "v-fresh-b", 300_000, 300_000);
      support.cache.putLocal("fresh-a", "v-fresh-a", 300_000, 300_000);
      support.cache.putLocal("stale", "v-stale", 300_000, 1_000);
      support.cache.putLocal("expired", "v-expired", 1_000, -1);
      clearInvocations(support.singleFlight);
      try {
        TimeSource.setTimeOffsetForTest(0L, 60_000L);

        Map<String, String> values = support.cache.lookupAll(
          List.of("fresh-b", "stale", "fresh-a", "expired", "absent"),
          true
        );

        assertThat(values).containsExactly(Map.entry("fresh-b", "v-fresh-b"), Map.entry("fresh-a", "v-fresh-a"));
        assertThat(support.cache.stats().hitCount()).isEqualTo(2);
        assertThat(support.cache.stats().missCount()).isEqualTo(3);
        assertThat(support.cache.<String>peek("stale")).as("stale stays resident").isEqualTo("v-stale");
        assertThat(support.l1.getIfPresent("expired")).as("hard-expired is evicted").isNull();
        assertThat(support.refreshRecords).isEmpty();
        verifyNoInteractions(support.singleFlight);
      } finally {
        TimeSource.setTimeOffsetForTest(0L, 0L);
      }
    }
  }

  @Test
  @DisplayName("an empty lookupAll batch counts nothing")
  void lookupAllEmptyBatch() {
    try (StampTestSupport support = new StampTestSupport()) {
      Map<String, String> values = support.cache.lookupAll(List.of(), true);

      assertThat(values).isEmpty();
      assertThat(support.cache.stats().hitCount()).isZero();
      assertThat(support.cache.stats().missCount()).isZero();
    }
  }

  @Test
  @DisplayName("served hits record the report flag and misses record no access")
  void reportFlagReachesAccessRecordOnlyOnServedHits() {
    try (StampTestSupport support = new StampTestSupport()) {
      AccessCounter accessCounter = mock(AccessCounter.class);
      HotKeyCache cache = new HotKeyCache(
        support.l1,
        support.singleFlight,
        support.lifecycle,
        new DefaultBackgroundRefresher(
          support.l1,
          new BackgroundReloader(Runnable::run, Runnable::run, 30_000L, null),
          support.lifecycle,
          10
        ),
        accessCounter,
        new BroadcastBuffer(support.scheduler, null, 500, null),
        support.clock,
        null
      );
      cache.putLocal("k", "v", 300_000, 30_000);
      clearInvocations(accessCounter);

      assertThat(cache.<String>lookup("k", false)).isEqualTo("v");
      assertThat(cache.<String>lookup("k", true)).isEqualTo("v");
      assertThat(cache.<Object>lookup("absent", true)).isNull();

      verify(accessCounter).record("k", false);
      verify(accessCounter).record("k", true);
      verify(accessCounter, never()).record(eq("absent"), anyBoolean());
      assertThat(cache.stats().hitCount()).isEqualTo(2);
      assertThat(cache.stats().missCount()).isEqualTo(1);
    }
  }
}
