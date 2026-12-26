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

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.RefreshPolicy;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.testkit.RecordingSyncSink;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Lifetime resolution for reads and refreshes, {@link RefreshPolicy} transaction semantics, and
 * the loader-free {@link HotKeyCache#getIfFresh(String, boolean)} probe.
 */
@ZetaContractTest
class TtlAndRefreshSpecTest {

  private static final String KEY = "users:42";

  private static ZetaFixture patternFixture(long hardMs, long softMs) {
    return ZetaFixture.builder()
      .cacheProperties(props -> props.setTtlJitter(0.0d))
      .policies(registry -> registry.pattern("users:*", rule -> rule.ttl(Ttl.fromMillis(hardMs, softMs))))
      .build();
  }

  @Test
  @DisplayName("single and batch misses inherit pattern TTL contracts or fall back to global defaults")
  void readFillsUsePatternContractOrGlobalDefaults() {
    try (ZetaFixture fixture = patternFixture(45_000L, 5_000L)) {
      assertThat(fixture.cache().get("users:1", () -> "v", GetPolicy.defaults())).isEqualTo("v");
      CacheEntry single = fixture.rawCache().getIfPresent("users:1");
      assertThat(single.getHardTtlMs()).isEqualTo(45_000L);
      assertThat(single.getSoftTtlMs()).isEqualTo(5_000L);

      Map<String, String> batch = fixture
        .cache()
        .getAll(List.of("users:2", "users:3"), keys -> Map.of("users:2", "v2", "users:3", "v3"), GetPolicy.defaults());
      assertThat(batch).containsEntry("users:2", "v2").containsEntry("users:3", "v3");
      for (String key : List.of("users:2", "users:3")) {
        CacheEntry entry = fixture.rawCache().getIfPresent(key);
        assertThat(entry.getHardTtlMs()).isEqualTo(45_000L);
        assertThat(entry.getSoftTtlMs()).isEqualTo(5_000L);
      }
    }

    try (ZetaFixture fixture = ZetaFixture.create()) {
      fixture.cache().get("plain", () -> "v", GetPolicy.defaults());
      CacheEntry entry = fixture.rawCache().getIfPresent("plain");
      assertThat(entry.getHardTtlMs()).isEqualTo(ZetaCacheProperties.DEFAULT_HARD_TTL_MS);
      assertThat(entry.getSoftTtlMs()).isZero();
    }
  }

  @Test
  @DisplayName("plan TTL declarations override or partially inherit pattern contracts without rewriting residents")
  void planDeclarationsAndResidentPreservation() {
    try (ZetaFixture fixture = patternFixture(45_000L, 5_000L)) {
      fixture
        .cache()
        .get("users:full", CacheLoader.supplying(() -> "v"), GetPolicy.defaults(), new TtlDeclaration(12_000L, -1L));
      assertThat(fixture.rawCache().getIfPresent("users:full").getHardTtlMs()).isEqualTo(12_000L);
      assertThat(fixture.rawCache().getIfPresent("users:full").getSoftTtlMs()).isZero();

      fixture
        .cache()
        .get("users:hard", CacheLoader.supplying(() -> "v"), GetPolicy.defaults(), new TtlDeclaration(12_000L, 0L));
      assertThat(fixture.rawCache().getIfPresent("users:hard").getHardTtlMs()).isEqualTo(12_000L);
      assertThat(fixture.rawCache().getIfPresent("users:hard").getSoftTtlMs()).isEqualTo(5_000L);

      fixture
        .cache()
        .get("users:soft", CacheLoader.supplying(() -> "v"), GetPolicy.defaults(), new TtlDeclaration(0L, -1L));
      assertThat(fixture.rawCache().getIfPresent("users:soft").getHardTtlMs()).isEqualTo(45_000L);
      assertThat(fixture.rawCache().getIfPresent("users:soft").getSoftTtlMs()).isZero();
    }

    try (ZetaFixture fixture = ZetaFixture.create()) {
      fixture.cache().put(KEY, "v1", 10_000L, 1_000L, false, false);

      assertThat(fixture.cache().get(KEY, () -> "ignored", GetPolicy.defaults())).isEqualTo("v1");
      assertThat(fixture.rawCache().getIfPresent(KEY).getHardTtlMs()).isEqualTo(10_000L);
      assertThat(fixture.rawCache().getIfPresent(KEY).getSoftTtlMs()).isEqualTo(1_000L);

      fixture.cache().refresh(KEY, () -> "v2", RefreshPolicy.defaults(), null);
      CacheEntry after = fixture.rawCache().getIfPresent(KEY);
      assertThat(after.value()).isEqualTo("v2");
      assertThat(after.getHardTtlMs()).isEqualTo(10_000L);
      assertThat(after.getSoftTtlMs()).isEqualTo(1_000L);
    }
  }

  @Test
  @DisplayName("cold refresh stores under the passed contract or global default; residents keep their lifetime")
  void refreshLifetimeContracts() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      fixture.cache().refresh("cold-contract", () -> "v", RefreshPolicy.defaults(), Ttl.fromMillis(30_000L, 0L));
      assertThat(fixture.rawCache().getIfPresent("cold-contract").getHardTtlMs()).isEqualTo(30_000L);
      assertThat(fixture.rawCache().getIfPresent("cold-contract").getSoftTtlMs()).isZero();

      fixture.cache().put(KEY, "old", 60_000L, 10_000L, false, false);
      fixture.cache().refresh(KEY, () -> "new", RefreshPolicy.defaults(), Ttl.fromMillis(30_000L, 0L));
      CacheEntry resident = fixture.rawCache().getIfPresent(KEY);
      assertThat(resident.value()).isEqualTo("new");
      assertThat(resident.getHardTtlMs()).isEqualTo(60_000L);
      assertThat(resident.getSoftTtlMs()).isEqualTo(10_000L);

      fixture.cache().refresh("cold-default", () -> "v", RefreshPolicy.defaults(), null);
      assertThat(fixture.rawCache().getIfPresent("cold-default").getHardTtlMs()).isEqualTo(
        ZetaCacheProperties.DEFAULT_HARD_TTL_MS
      );
    }
  }

  @Test
  @DisplayName("RefreshPolicy factories and copy setters cover all four immutable combinations")
  void refreshPolicyFactoriesAndCopies() {
    RefreshPolicy defaults = RefreshPolicy.defaults();
    assertThat(defaults.isSync()).isFalse();
    assertThat(defaults.isImmediate()).isFalse();
    assertThat(RefreshPolicy.synced().isSync()).isTrue();
    assertThat(RefreshPolicy.synced().isImmediate()).isFalse();
    assertThat(RefreshPolicy.immediate().isSync()).isFalse();
    assertThat(RefreshPolicy.immediate().isImmediate()).isTrue();
    assertThat(RefreshPolicy.syncedImmediate().isSync()).isTrue();
    assertThat(RefreshPolicy.syncedImmediate().isImmediate()).isTrue();

    assertThat(defaults.withSync(true)).isSameAs(RefreshPolicy.synced());
    assertThat(defaults.withImmediate(true)).isSameAs(RefreshPolicy.immediate());
    assertThat(RefreshPolicy.syncedImmediate().withSync(false)).isSameAs(RefreshPolicy.immediate());
    assertThat(RefreshPolicy.syncedImmediate().withImmediate(false)).isSameAs(RefreshPolicy.synced());
  }

  @Test
  @DisplayName("non-immediate refresh defers until afterCommit while immediate policies execute inline")
  void refreshTransactionDeferral() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      TransactionSynchronizationManager.initSynchronization();
      TransactionSynchronizationManager.setActualTransactionActive(true);
      try {
        fixture.cache().refresh("local-k", () -> "v-local", RefreshPolicy.defaults(), null);
        fixture.cache().refresh("synced-k", () -> "v-synced", RefreshPolicy.synced(), null);

        assertThat(fixture.rawCache().getIfPresent("local-k")).isNull();
        assertThat(fixture.rawCache().getIfPresent("synced-k")).isNull();
        assertThat(fixture.syncSink().count()).isZero();

        TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);
        fixture.broadcastBuffer().flush();
        fixture.drainTasks();

        assertThat(fixture.cache().<String>peek("local-k")).isEqualTo("v-local");
        assertThat(fixture.cache().<String>peek("synced-k")).isEqualTo("v-synced");
        WireCodec.SingleSync sent = (WireCodec.SingleSync) RecordingSyncSink.decode(fixture.syncSink().only());
        assertThat(sent.event().type()).isEqualTo(SyncType.REFRESH);
        assertThat(sent.event().key()).isEqualTo("synced-k");
      } finally {
        TransactionSynchronizationManager.clear();
      }
    }

    try (ZetaFixture fixture = ZetaFixture.create()) {
      TransactionSynchronizationManager.initSynchronization();
      TransactionSynchronizationManager.setActualTransactionActive(true);
      try {
        AtomicInteger calls = new AtomicInteger();
        fixture.cache().refresh("local-imm", () -> "v-" + calls.incrementAndGet(), RefreshPolicy.immediate(), null);
        fixture
          .cache()
          .refresh("synced-imm", () -> "v-" + calls.incrementAndGet(), RefreshPolicy.syncedImmediate(), null);
        fixture.broadcastBuffer().flush();
        fixture.drainTasks();

        assertThat(calls).hasValue(2);
        assertThat(TransactionSynchronizationManager.getSynchronizations()).isEmpty();
        assertThat(fixture.cache().<String>peek("local-imm")).isEqualTo("v-1");
        assertThat(fixture.cache().<String>peek("synced-imm")).isEqualTo("v-2");
        WireCodec.SingleSync sent = (WireCodec.SingleSync) RecordingSyncSink.decode(fixture.syncSink().only());
        assertThat(sent.event().key()).isEqualTo("synced-imm");
      } finally {
        TransactionSynchronizationManager.clear();
      }
    }
  }

  @Test
  @DisplayName("getIfFresh serves fresh hits, misses absent/stale entries, and evicts hard-expired entries")
  void getIfFreshProbeStates(VirtualClock clock) {
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .clock(clock)
        .cacheProperties(props -> props.setTtlJitter(0.0d))
        .build()
    ) {
      assertThat(fixture.cache().<Object>getIfFresh("absent", true)).isNull();
      assertThat(fixture.cache().stats().hitCount()).isZero();
      assertThat(fixture.cache().stats().missCount()).isZero();

      fixture.cache().put("fresh", "vf", 300_000L, 30_000L, false, false);
      fixture.cache().put("soft", "vs", 300_000L, 1_000L, false, false);
      fixture.cache().put("hard", "vh", 1_000L, -1L, false, false);

      assertThat(fixture.cache().<String>getIfFresh("fresh", true)).isEqualTo("vf");
      assertThat(fixture.cache().stats().hitCount()).isEqualTo(1L);
      assertThat(fixture.cache().stats().missCount()).isZero();

      clock.advance(Duration.ofSeconds(60));

      assertThat(fixture.cache().<Object>getIfFresh("soft", true)).isNull();
      assertThat(fixture.cache().<String>peek("soft")).isEqualTo("vs");
      assertThat(fixture.cache().<Object>getIfFresh("hard", true)).isNull();
      assertThat(fixture.rawCache().getIfPresent("hard")).isNull();
      assertThat(fixture.cache().stats().hitCount()).isEqualTo(1L);
    }
  }
}
