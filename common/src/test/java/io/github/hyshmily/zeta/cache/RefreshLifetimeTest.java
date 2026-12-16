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

import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlContract;
import io.github.hyshmily.zeta.cache.cachesupport.policy.RefreshPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Pins the lifetime a refresh stores an absent key under: a declared pattern contract wins over the
 * global default, while a live resident always keeps its own lifetime.
 */
class RefreshLifetimeTest {

  private static final String KEY = "users:42";

  @Test
  @DisplayName("a refresh of an absent key stores under the pattern contract, not the global default")
  void coldRefreshUsesThePatternContract() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.refresh(KEY, () -> "v", RefreshPolicy.defaults(), new TtlContract(30_000L, 0L));

      CacheEntry entry = support.l1.getIfPresent(KEY);
      assertThat(entry).isNotNull();
      assertThat(entry.getHardTtlMs()).isEqualTo(30_000L);
      assertThat(entry.getSoftTtlMs()).isZero();
    }
  }

  @Test
  @DisplayName("a live resident keeps its own lifetime even when the caller passes a contract")
  void aLiveResidentKeepsItsOwnLifetime() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.putLocal(KEY, "old", 60_000L, 10_000L);

      support.cache.refresh(KEY, () -> "new", RefreshPolicy.defaults(), new TtlContract(30_000L, 0L));

      CacheEntry entry = support.l1.getIfPresent(KEY);
      assertThat(entry).isNotNull();
      assertThat(entry.getValue()).isEqualTo("new");
      assertThat(entry.getHardTtlMs()).as("the resident's own lifetime wins").isEqualTo(60_000L);
      assertThat(entry.getSoftTtlMs()).isEqualTo(10_000L);
    }
  }

  @Test
  @DisplayName("no contract at all keeps the documented global fallback")
  void noContractFallsBackToTheGlobalDefault() {
    try (StampTestSupport support = new StampTestSupport()) {
      support.cache.refresh(KEY, () -> "v", RefreshPolicy.defaults(), null);

      CacheEntry entry = support.l1.getIfPresent(KEY);
      assertThat(entry).isNotNull();
      assertThat(entry.getHardTtlMs()).isEqualTo(ZetaProperties.DEFAULT_HARD_TTL_MS);
    }
  }
}
