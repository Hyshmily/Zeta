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

import io.github.hyshmily.zeta.cache.cachesupport.loader.BatchCacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.policy.GetPolicy;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Pins the batch loader seams on {@link HotKeyCache#getAll}: misses load in one {@code loadBatch}
 * call under per-key admission, soft-expired hits refresh in one {@code reloadBatch} call, and a
 * declined value is served without being stored.
 */
@DisplayName("HotKeyCache batch read through BatchCacheLoader")
class BatchLoadAdmissionTest {

  @Test
  @DisplayName("a declined value is served by the batch read and never stored")
  void declinedValueIsServedButNotStored() {
    try (StampTestSupport support = new StampTestSupport(null)) {
      RecordingBatchLoader loader = new RecordingBatchLoader();
      loader.admit = false;

      Map<String, String> first = support.cache.getAll(List.of("a"), loader, GetPolicy.defaults());
      Map<String, String> second = support.cache.getAll(List.of("a"), loader, GetPolicy.defaults());

      assertThat(first).containsEntry("a", "v-a");
      assertThat(second).containsEntry("a", "v-a");
      assertThat(support.cache.<String>peek("a")).isNull();
      assertThat(loader.loadCalls).as("a declined value is never cached, so the next batch loads again").hasValue(2);
    }
  }

  @Test
  @DisplayName("batch misses load through one loadBatch call, not per-key or reloadBatch")
  void missLoadsThroughLoadBatchInOneCall() {
    try (StampTestSupport support = new StampTestSupport(null)) {
      RecordingBatchLoader loader = new RecordingBatchLoader();

      Map<String, String> result = support.cache.getAll(List.of("a", "b"), loader, GetPolicy.defaults());

      assertThat(result).containsEntry("a", "v-a").containsEntry("b", "v-b");
      assertThat(loader.loadCalls).hasValue(1);
      assertThat(loader.reloadCalls).hasValue(0);
    }
  }

  @Test
  @DisplayName("multiple soft-expired hits are served stale and refreshed in one reloadBatch call")
  void softExpiredHitsRefreshInOneReloadBatchCall() throws InterruptedException {
    try (StampTestSupport support = new StampTestSupport(null)) {
      RecordingBatchLoader loader = new RecordingBatchLoader();
      support.cache.putLocal("k1", "old1", 60_000L, 1L);
      support.cache.putLocal("k2", "old2", 60_000L, 1L);
      // The soft deadline is minted from the process-wide monotonic clock, so the window has to be
      // spent in real time; the harness runs the refresher inline, making the refresh synchronous.
      Thread.sleep(5L);

      Map<String, String> result = support.cache.getAll(List.of("k1", "k2"), loader, GetPolicy.defaults());

      assertThat(result).containsEntry("k1", "old1").containsEntry("k2", "old2");
      assertThat(loader.loadCalls).as("soft-expired hits are not misses").hasValue(0);
      assertThat(loader.reloadCalls).as("all soft-expired keys in one shard refresh in one call").hasValue(1);
      assertThat(loader.reloadedBatches)
        .singleElement()
        .satisfies(keys -> assertThat(keys).containsExactlyInAnyOrder("k1", "k2"));
      assertThat(support.cache.<String>peek("k1")).isEqualTo("r-k1");
      assertThat(support.cache.<String>peek("k2")).isEqualTo("r-k2");
    }
  }

  @Test
  @DisplayName("a mixed batch serves fresh hits, reloads stale hits in one batch, and loads misses in one batch")
  void mixedFreshStaleAndMissBatchUsesEachSeamOnce() throws InterruptedException {
    try (StampTestSupport support = new StampTestSupport(null)) {
      RecordingBatchLoader loader = new RecordingBatchLoader();
      support.cache.putLocal("fresh", "f0", 60_000L, 30_000L);
      support.cache.putLocal("stale", "s0", 60_000L, 1L);
      Thread.sleep(5L);

      Map<String, String> result = support.cache.getAll(
        List.of("fresh", "stale", "miss"),
        loader,
        GetPolicy.defaults()
      );

      assertThat(result).containsExactlyInAnyOrderEntriesOf(Map.of("fresh", "f0", "stale", "s0", "miss", "v-miss"));
      assertThat(loader.loadCalls).hasValue(1);
      assertThat(loader.loadedBatches)
        .singleElement()
        .satisfies(keys -> assertThat(keys).containsExactly("miss"));
      assertThat(loader.reloadCalls).hasValue(1);
      assertThat(loader.reloadedBatches)
        .singleElement()
        .satisfies(keys -> assertThat(keys).containsExactly("stale"));
      assertThat(support.cache.<String>peek("stale")).isEqualTo("r-stale");
      assertThat(support.cache.<String>peek("miss")).isEqualTo("v-miss");
    }
  }

  @Test
  @DisplayName("BatchCacheLoader.admitting(Function, Predicate) admits only non-null predicate-passing values")
  void valueOnlyBatchAdmittingSkipsNullAndDeclinedValuesInGetAll() {
    try (StampTestSupport support = new StampTestSupport(null)) {
      BatchCacheLoader<String, String> loader = BatchCacheLoader.admitting(
        keys -> {
          Map<String, String> out = new LinkedHashMap<>();
          out.put("admit", "ok-1");
          out.put("decline", "skip-2");
          out.put("missing", null);
          return out;
        },
        value -> value.startsWith("ok-")
      );

      Map<String, String> result = support.cache.getAll(
        List.of("admit", "decline", "missing"),
        loader,
        GetPolicy.defaults()
      );

      assertThat(result).containsExactlyInAnyOrderEntriesOf(Map.of("admit", "ok-1", "decline", "skip-2"));
      assertThat(support.cache.<String>peek("admit")).isEqualTo("ok-1");
      assertThat(support.cache.<String>peek("decline")).isNull();
      assertThat(support.cache.<String>peek("missing")).isNull();
    }
  }

  @Test
  @DisplayName("a throwing isCacheable declines only its key and does not fail the batch")
  void throwingIsCacheableDeclinesOnlyItsKey() {
    try (StampTestSupport support = new StampTestSupport(null)) {
      BatchCacheLoader<String, String> loader = new BatchCacheLoader<>() {
        @Override
        public Map<String, String> loadBatch(Set<String> keys) {
          Map<String, String> out = new LinkedHashMap<>();
          for (String key : keys) {
            out.put(key, "v-" + key);
          }
          return out;
        }

        @Override
        public boolean isCacheable(String key, String value) {
          if (key.equals("a")) {
            throw new IllegalStateException("broken predicate");
          }
          return true;
        }
      };

      Map<String, String> result = support.cache.getAll(List.of("a", "b"), loader, GetPolicy.defaults());

      assertThat(result).containsExactlyInAnyOrderEntriesOf(Map.of("a", "v-a", "b", "v-b"));
      assertThat(support.cache.<String>peek("a")).isNull();
      assertThat(support.cache.<String>peek("b")).isEqualTo("v-b");
    }
  }

  /** A batch loader that records each loadBatch / reloadBatch call and admits per test. */
  private static final class RecordingBatchLoader implements BatchCacheLoader<String, String> {

    private final AtomicInteger loadCalls = new AtomicInteger();
    private final AtomicInteger reloadCalls = new AtomicInteger();
    private final List<Set<String>> loadedBatches = new ArrayList<>();
    private final List<Set<String>> reloadedBatches = new ArrayList<>();
    private boolean admit = true;

    @Override
    public Map<String, String> loadBatch(Set<String> keys) {
      loadCalls.incrementAndGet();
      loadedBatches.add(keys);
      return buildMap(keys, "v-");
    }

    @Override
    public Map<String, String> reloadBatch(Set<String> keys) {
      reloadCalls.incrementAndGet();
      reloadedBatches.add(keys);
      return buildMap(keys, "r-");
    }

    @Override
    public boolean isCacheable(String key, String value) {
      return admit;
    }

    private static Map<String, String> buildMap(Set<String> keys, String prefix) {
      Map<String, String> out = new LinkedHashMap<>();
      for (String key : keys) {
        out.put(key, prefix + key);
      }
      return out;
    }
  }
}
