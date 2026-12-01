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

import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.sync.local.SyncEvent;
import io.github.hyshmily.zeta.sync.local.SyncHook;

import io.github.hyshmily.zeta.sync.local.SyncType;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * A sync message is forwarded by every Worker, so the same clear or value arrives once per Worker.
 * These tests pin the receiver's de-duplication: one sweep per clear watermark, and one local stamp
 * per peer stamp refused by the anti-drift guard.
 */
class ForwardedSyncTest {

  @Test
  @DisplayName("a repeated full clear sweeps once and leaves entries newer than its stamp")
  void repeatedFullClear_sweepsOnce() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.l1.put("live", StampTestSupport.entry("v", 1L));
      List<Integer> affected = new ArrayList<>();
      TestSync handler = new TestSync(support.l1, null, support.lifecycle, List.of(clearHook(affected)));

      handler.handleClearAll(50L);
      support.l1.put("newer", StampTestSupport.entry("v", 60L));
      handler.handleClearAll(50L);

      assertThat(affected).containsExactly(1);
      assertThat(support.l1.asMap()).containsOnlyKeys("newer");
    }
  }

  @Test
  @DisplayName("a repeated prefix clear sweeps once")
  void repeatedPrefixClear_sweepsOnce() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.l1.put("user:1", StampTestSupport.entry("v", 1L));
      List<Integer> affected = new ArrayList<>();
      TestSync handler = new TestSync(support.l1, null, support.lifecycle, List.of(clearHook(affected)));

      handler.handleClearPrefix("user:", 50L);
      support.l1.put("user:2", StampTestSupport.entry("v", 60L));
      handler.handleClearPrefix("user:", 50L);

      assertThat(affected).containsExactly(1);
      assertThat(support.l1.asMap()).containsOnlyKeys("user:2");
    }
  }

  @Test
  @DisplayName("a refused peer stamp is re-stamped once, so a duplicate cannot overwrite a local write")
  void refusedPeerStamp_isReusedAcrossCopies() {
    try (StampTestSupport support = new StampTestSupport()) {
      AtomicInteger loads = new AtomicInteger();
      CacheLoader<String, Object> loader = new CacheLoader<>() {
        @Override
        public Object load(String key) {
          return "fresh";
        }

        @Override
        public Object reload(String key) {
          loads.incrementAndGet();
          return "fresh";
        }
      };
      TestSync handler = TestSync.withClock(support.l1, loader, support.lifecycle, List.of(), support.clock);
      support.l1.put("k", StampTestSupport.entry("original", 0L));
      SyncEvent refresh = new SyncEvent(1L, "k", SyncType.REFRESH, 100L);

      handler.handleRefresh(refresh);
      assertThat(loads).hasValue(1);
      assertThat(((CacheEntry) support.l1.getIfPresent("k")).getValue()).isEqualTo("fresh");

      long localVersion = support.stamps.incrementAndGet();
      support.l1.put("k", StampTestSupport.entry("local", localVersion));

      handler.handleRefresh(refresh);

      assertThat(loads).hasValue(1);
      CacheEntry kept = (CacheEntry) support.l1.getIfPresent("k");
      assertThat(kept.getValue()).isEqualTo("local");
      assertThat(kept.getDataVersion()).isEqualTo(localVersion);
    }
  }

  private static SyncHook clearHook(List<Integer> affected) {
    return new SyncHook() {
      @Override
      public void afterClear(List<SyncEvent> clears, int affectedEntries) {
        affected.add(affectedEntries);
      }
    };
  }
}
