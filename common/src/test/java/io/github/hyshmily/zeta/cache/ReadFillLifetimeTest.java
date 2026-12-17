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

import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlContract;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.policy.GetPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.RefreshPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The read path never accepts a TTL: an implicit fill stores under the declaring plan's static
 * lifetime, then the key's pattern TTL contract, then the live global defaults, and reads/refreshes
 * never rewrite a resident entry's declared durations.
 */
@DisplayName("Read fill lifetime")
class ReadFillLifetimeTest {

  @Test
  @DisplayName("a single-key miss stores under the key's pattern TTL contract")
  void singleKeyMissUsesPatternContract() {
    try (StampTestSupport support = new StampTestSupport(null, key -> new TtlContract(45_000L, 5_000L))) {
      assertThat(support.cache.get("users:1", () -> "v", GetPolicy.defaults())).isEqualTo("v");

      CacheEntry entry = support.l1.getIfPresent("users:1");
      assertThat(entry).isNotNull();
      assertThat(entry.getHardTtlMs()).isEqualTo(45_000L);
      assertThat(entry.getSoftTtlMs()).isEqualTo(5_000L);
    }
  }

  @Test
  @DisplayName("a batch fill resolves the pattern contract for each loaded key")
  void batchFillUsesPatternContract() {
    try (StampTestSupport support = new StampTestSupport(null, key -> new TtlContract(45_000L, 5_000L))) {
      Map<String, String> loaded = support.cache.getAll(
        List.of("users:1", "users:2"),
        keys -> Map.of("users:1", "v1", "users:2", "v2"),
        GetPolicy.defaults()
      );

      assertThat(loaded).containsEntry("users:1", "v1").containsEntry("users:2", "v2");
      for (String key : List.of("users:1", "users:2")) {
        CacheEntry entry = support.l1.getIfPresent(key);
        assertThat(entry).isNotNull();
        assertThat(entry.getHardTtlMs()).isEqualTo(45_000L);
        assertThat(entry.getSoftTtlMs()).isEqualTo(5_000L);
      }
    }
  }

  @Test
  @DisplayName("a fill without a pattern resolver falls back to the live global defaults")
  void fillFallsBackToGlobalDefaults() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.get("users:1", () -> "v", GetPolicy.defaults());

      CacheEntry entry = support.l1.getIfPresent("users:1");
      assertThat(entry).isNotNull();
      assertThat(entry.getHardTtlMs()).isEqualTo(support.lifecycle.ttlPolicy().effectiveHardTtlMs());
      assertThat(entry.getSoftTtlMs()).isEqualTo(support.lifecycle.ttlPolicy().effectiveSoftTtlMs());
    }
  }

  @Test
  @DisplayName("a plan-declared static lifetime wins for the fill its read creates")
  void planDeclaredLifetimeWinsForItsOwnRead() {
    try (StampTestSupport support = new StampTestSupport(null, key -> new TtlContract(45_000L, 5_000L))) {
      support.cache.get(
        "users:1",
        CacheLoader.supplying(() -> "v"),
        GetPolicy.defaults(),
        new TtlDeclaration(12_000L, -1L)
      );

      CacheEntry entry = support.l1.getIfPresent("users:1");
      assertThat(entry).isNotNull();
      assertThat(entry.getHardTtlMs()).isEqualTo(12_000L);
      assertThat(entry.getSoftTtlMs()).as("-1 disables the soft window").isZero();
    }
  }

  @Test
  @DisplayName("a partial hard declaration inherits the key's pattern soft window")
  void partialHardDeclarationInheritsPatternSoftTtl() {
    try (StampTestSupport support = new StampTestSupport(null, key -> new TtlContract(45_000L, 5_000L))) {
      support.cache.get(
        "users:1",
        CacheLoader.supplying(() -> "v"),
        GetPolicy.defaults(),
        new TtlDeclaration(12_000L, 0L)
      );

      CacheEntry entry = support.l1.getIfPresent("users:1");
      assertThat(entry).isNotNull();
      assertThat(entry.getHardTtlMs()).isEqualTo(12_000L);
      assertThat(entry.getSoftTtlMs()).isEqualTo(5_000L);
    }
  }

  @Test
  @DisplayName("a partial soft-disable declaration inherits the key's pattern hard lifetime")
  void partialSoftDisableInheritsPatternHardTtl() {
    try (StampTestSupport support = new StampTestSupport(null, key -> new TtlContract(45_000L, 5_000L))) {
      support.cache.get("users:1", CacheLoader.supplying(() -> "v"), GetPolicy.defaults(), new TtlDeclaration(0L, -1L));

      CacheEntry entry = support.l1.getIfPresent("users:1");
      assertThat(entry).isNotNull();
      assertThat(entry.getHardTtlMs()).isEqualTo(45_000L);
      assertThat(entry.getSoftTtlMs()).isZero();
    }
  }

  @Test
  @DisplayName("a read hit and a value-only refresh keep the resident entry's declared durations")
  void readsAndRefreshesNeverRewriteLifetimes() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.putLocal("users:1", "v1", 10_000L, 1_000L);

      assertThat(support.cache.get("users:1", () -> "replacement", GetPolicy.defaults())).isEqualTo("v1");
      CacheEntry afterHit = support.l1.getIfPresent("users:1");
      assertThat(afterHit.getHardTtlMs()).isEqualTo(10_000L);
      assertThat(afterHit.getSoftTtlMs()).isEqualTo(1_000L);

      support.cache.refresh("users:1", () -> "v2", RefreshPolicy.defaults(), null);
      CacheEntry afterRefresh = support.l1.getIfPresent("users:1");
      assertThat(afterRefresh.getValue()).isEqualTo("v2");
      assertThat(afterRefresh.getHardTtlMs()).isEqualTo(10_000L);
      assertThat(afterRefresh.getSoftTtlMs()).isEqualTo(1_000L);
    }
  }
}
