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

import io.github.hyshmily.zeta.cache.cachesupport.policy.RefreshPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.EntryDraft;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * A write never travels: {@code put} and {@code putAll} apply the value locally and announce a
 * versioned invalidation, so every peer drops its copy and reloads the key through its own loader.
 * A value-only refresh still asks peers to reload instead of dropping.
 */
class WriteSyncSemanticsTest {

  @Test
  @DisplayName("a synced put applies locally and invalidates the key on peers")
  void syncedPutInvalidatesPeers() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.putThrough("k", "v", 0L, 0L);

      assertThat(support.cache.<String>peek("k")).isEqualTo("v");
      assertThat(support.invalidations).hasSize(1);
      assertThat(support.invalidations.get(0).key()).isEqualTo("k");
      assertThat(support.invalidations.get(0).version())
        .as("the announcement carries the stamp the local entry was stored under")
        .isEqualTo(support.l1.getIfPresent("k").getDataVersion());
      assertThat(support.refreshRecords).isEmpty();
      assertThat(support.batchedInvalidations).isEmpty();
    }
  }

  @Test
  @DisplayName("a local put announces nothing")
  void localPutAnnouncesNothing() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.putLocal("k", "v", 0L, 0L);

      assertThat(support.cache.<String>peek("k")).isEqualTo("v");
      assertThat(support.invalidations).isEmpty();
      assertThat(support.refreshRecords).isEmpty();
      assertThat(support.batchedInvalidations).isEmpty();
    }
  }

  @Test
  @DisplayName("a synced batch announces one invalidation per applied key")
  void syncedPutAllAnnouncesOneBatch() {
    try (StampTestSupport support = new StampTestSupport()) {
      Map<String, Object> entries = new LinkedHashMap<>();
      entries.put("a", "1");
      entries.put("b", "2");

      support.cache.putAll(entries, 0L, 0L, true);

      assertThat(support.batchedInvalidations)
        .extracting(entry -> entry.key())
        .containsExactly("a", "b");
      assertThat(support.invalidations).as("a batch is one frame, not one send per key").isEmpty();
      assertThat(support.refreshRecords).isEmpty();
    }
  }

  @Test
  @DisplayName("a batch write that is not synced announces nothing")
  void localPutAllAnnouncesNothing() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.putAll(Map.of("a", "1"), 0L, 0L, false);

      assertThat(support.batchedInvalidations).isEmpty();
      assertThat(support.invalidations).isEmpty();
    }
  }

  @Test
  @DisplayName("a write refused by a higher resident stamp is not announced")
  void refusedWriteIsNotAnnounced() {
    try (StampTestSupport support = new StampTestSupport()) {
      // The resident holds stamp 100; the write allocates 1 and loses the version guard.
      support.l1.put("k", StampTestSupport.entry("newer", 100L));

      support.cache.putThrough("k", "stale", 0L, 0L);

      assertThat(support.cache.<String>peek("k")).isEqualTo("newer");
      assertThat(support.invalidations).isEmpty();
    }
  }

  /**
   * The refresh samples its TTL fallback before blocking I/O. A resident installed during that I/O
   * owns the write, so its own (short) TTL must win over the global default sampled beforehand.
   */
  @Test
  @DisplayName("a refresh keeps the TTL of a resident installed while its loader was in I/O")
  void refreshKeepsTheResidentsTtlAcrossBlockingIo() throws Exception {
    try (StampTestSupport support = new StampTestSupport()) {
      CountDownLatch loaderEntered = new CountDownLatch(1);
      CountDownLatch residentInstalled = new CountDownLatch(1);
      ExecutorService pool = Executors.newSingleThreadExecutor();
      try {
        Future<?> refresh = pool.submit(() ->
          support.cache.refresh(
            "k",
            () -> {
              loaderEntered.countDown();
              try {
                assertThat(residentInstalled.await(5, TimeUnit.SECONDS)).isTrue();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
              }
              return "fresh";
            },
            RefreshPolicy.defaults(),
            null
          )
        );
        assertThat(loaderEntered.await(5, TimeUnit.SECONDS)).isTrue();

        // A lower-versioned resident with a short declared TTL lands while the loader is away.
        CacheEntry shortLived = EntryDraft.blank(null)
          .value("short")
          .version(0L)
          .ttl(1_000L, 500L)
          .expiryAt(Long.MAX_VALUE, Long.MAX_VALUE)
          .build();
        support.l1.put("k", shortLived);
        residentInstalled.countDown();
        refresh.get(5, TimeUnit.SECONDS);
      } finally {
        residentInstalled.countDown();
        pool.shutdownNow();
      }

      CacheEntry stored = support.l1.getIfPresent("k");
      assertThat(stored).isNotNull();
      assertThat(stored.getHardTtlMs()).as("the live resident's TTL, not the pre-I/O default").isEqualTo(1_000L);
      assertThat(stored.getSoftTtlMs()).isEqualTo(500L);
    }
  }

  @Test
  @DisplayName("a synced refresh still asks peers to reload the value")
  void syncedRefreshRecordsAReloadHint() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.refresh("k", () -> "v", RefreshPolicy.synced(), null);

      assertThat(support.refreshRecords).hasSize(1);
      assertThat(support.refreshRecords.get(0).key()).isEqualTo("k");
      assertThat(support.invalidations).as("a refresh must not drop the peer's copy").isEmpty();
    }
  }
}
