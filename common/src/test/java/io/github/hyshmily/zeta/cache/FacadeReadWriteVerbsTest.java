/*
 * Copyright 2026 Hyshmied.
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.DefaultZeta;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BatchCacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.policy.RefreshPolicy;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Pins the facade verbs that carry no loader of their own: a refresh through the key's registered
 * pattern loader, a loader-shaped refresh batch, the prefix sweep, the diagnostic entry snapshot
 * and the cache-only request read.
 */
@DisplayName("Zeta refresh, clearPrefix and peekEntry verbs")
class FacadeReadWriteVerbsTest {

  private static final String KEY = "users:u-1";

  private static Zeta facade(HotKeyCache cache, KeyPolicyRegistry policies) {
    return new DefaultZeta(cache, null, null, policies, null);
  }

  @Test
  @DisplayName("refresh renews a resident key through its pattern's registered loader")
  void refreshUsesThePatternLoader() {
    try (StampTestSupport support = new StampTestSupport(null)) {
      AtomicInteger reloads = new AtomicInteger();
      KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
      policies.registerProgrammaticPattern(
        KeyPattern.parse("users:*"),
        null,
        null,
        key -> {
          reloads.incrementAndGet();
          return "fresh";
        },
        null
      );
      policies.validateAndFreeze();
      Zeta zeta = facade(support.cache, policies);
      support.cache.putLocal(KEY, "old", 0L, 0L);

      zeta.refresh(KEY);

      assertThat(reloads).hasValue(1);
      assertThat(support.cache.<String>peek(KEY)).isEqualTo("fresh");
    }
  }

  @Test
  @DisplayName("refresh without a registered loader is a wiring error, not a silent no-op")
  void refreshWithoutALoaderFails() {
    try (StampTestSupport support = new StampTestSupport(null)) {
      KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
      policies.registerProgrammaticPattern(KeyPattern.parse("users:*"), null, null, null, null);
      policies.validateAndFreeze();
      Zeta zeta = facade(support.cache, policies);

      assertThatThrownBy(() -> zeta.refresh(KEY))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no pattern declares a background loader for key 'users:u-1'");
    }
  }

  @Test
  @DisplayName(
    "a batch-loader refresh reloads all keys in one call, honors isCacheable, and preserves omitted residents"
  )
  void refreshAllRenewsEveryKeyInOneBatchCall() {
    try (StampTestSupport support = new StampTestSupport(null)) {
      Zeta zeta = facade(support.cache, null);
      support.cache.putLocal("a", "old-a", 0L, 0L);
      support.cache.putLocal("b", "old-b", 0L, 0L);
      support.cache.putLocal("c", "old-c", 0L, 0L);
      AtomicInteger calls = new AtomicInteger();
      BatchCacheLoader<String, String> loader = BatchCacheLoader.admitting(
        keys -> {
          calls.incrementAndGet();
          return Map.of("a", "new-a", "b", "skip-b");
        },
        (key, value) -> !"skip-b".equals(value)
      );

      zeta.refreshAll(List.of("a", "b", "c", "a"), loader, RefreshPolicy.synced());

      assertThat(calls).as("single batch reload call, no N+1").hasValue(1);
      assertThat(support.cache.<String>peek("a")).isEqualTo("new-a");
      assertThat(support.cache.<String>peek("b")).as("declined value leaves resident untouched").isEqualTo("old-b");
      assertThat(support.cache.<String>peek("c")).as("omitted key leaves resident untouched").isEqualTo("old-c");
      assertThat(support.refreshRecords)
        .extracting(entry -> entry.key())
        .containsExactly("a");
    }
  }

  @Test
  @DisplayName("clearPrefix sweeps one key family and leaves the others resident")
  void clearPrefixSweepsOnlyItsFamily() {
    try (StampTestSupport support = new StampTestSupport(null)) {
      Zeta zeta = facade(support.cache, null);
      support.cache.putLocal("users:1", "u1", 0L, 0L);
      support.cache.putLocal("users:2", "u2", 0L, 0L);
      support.cache.putLocal("orders:1", "o1", 0L, 0L);

      zeta.clearPrefix("users:");

      assertThat(support.cache.<String>peek("users:1")).isNull();
      assertThat(support.cache.<String>peek("users:2")).isNull();
      assertThat(support.cache.<String>peek("orders:1")).isEqualTo("o1");
    }
  }

  @Test
  @DisplayName("clearPrefix matches the key verbatim: 'user' reaches 'users:1' as well")
  void clearPrefixHasNoSegmentBoundary() {
    try (StampTestSupport support = new StampTestSupport(null)) {
      Zeta zeta = facade(support.cache, null);
      support.cache.putLocal("users:1", "u1", 0L, 0L);
      support.cache.putLocal("user_auth:1", "a1", 0L, 0L);
      support.cache.putLocal("orders:1", "o1", 0L, 0L);

      // Documented flat-key behaviour: a scheme that sweeps by prefix must end its segments with
      // the separator, or the sweep collects every sibling that shares the stem.
      zeta.clearPrefix("user");

      assertThat(support.cache.<String>peek("users:1")).isNull();
      assertThat(support.cache.<String>peek("user_auth:1")).isNull();
      assertThat(support.cache.<String>peek("orders:1")).isEqualTo("o1");
    }
  }

  @Test
  @DisplayName("peekEntry answers a snapshot of the resident entry, or null when none is servable")
  void peekEntryAnswersASnapshot() {
    try (StampTestSupport support = new StampTestSupport(null)) {
      Zeta zeta = facade(support.cache, null);
      support.cache.putLocal(KEY, "v", 60_000L, 30_000L);

      EntryView view = Objects.requireNonNull(zeta.peekEntry(KEY));

      assertThat(view.valueAs(String.class)).isEqualTo("v");
      assertThat(view.hasSoftTtl()).isTrue();
      assertThat(view.remainingHardMs()).isPositive();
      assertThat(zeta.peekEntry("absent")).isNull();
    }
  }

  @Test
  @DisplayName("peekAll and peekEntries quietly return live entries, evict hard-expired ones, and skip invalid keys")
  void peekAllAndPeekEntriesAreQuietAndEvictHardExpired() throws InterruptedException {
    try (StampTestSupport support = new StampTestSupport(null)) {
      Zeta zeta = facade(support.cache, null);
      support.cache.putLocal("fresh", "v-fresh", 60_000L, 30_000L);
      support.cache.putLocal("stale", "v-stale", 60_000L, 1L);
      support.cache.putLocal("expired", "v-expired", 1L, -1L);
      Thread.sleep(5L);

      Map<String, String> values = zeta.peekAll(
        Arrays.asList("fresh", null, " ", "stale", "expired", "absent", "fresh")
      );
      Map<String, EntryView> views = zeta.peekEntries(Arrays.asList("fresh", "stale", "expired", "absent"));

      assertThat(values).containsExactly(Map.entry("fresh", "v-fresh"), Map.entry("stale", "v-stale"));
      assertThat(views).containsOnlyKeys("fresh", "stale");
      assertThat(views.get("fresh").isFresh()).isTrue();
      assertThat(views.get("stale").isStale()).isTrue();
      assertThat(support.l1.getIfPresent("expired")).as("hard-expired entry evicted on peek").isNull();
      assertThat(zeta.stats().hitCount()).as("batch peeks must stay stats-quiet").isZero();
      assertThat(zeta.stats().missCount()).isZero();
    }
  }

  @Test
  @DisplayName("typed peek and peekAll return matching types, drop mismatched types cleanly, and reject null Class")
  void typedPeekAndPeekAllGuardTypesWithoutClassCastException() {
    try (StampTestSupport support = new StampTestSupport(null)) {
      Zeta zeta = facade(support.cache, null);
      support.cache.putLocal("str", "hello", 60_000L, 0L);
      support.cache.putLocal("num", 42, 60_000L, 0L);

      String str = zeta.peek("str", String.class);
      String mismatched = zeta.peek("num", String.class);
      Map<String, String> strings = zeta.peekAll(List.of("str", "num", "absent"), String.class);

      assertThat(str).isEqualTo("hello");
      assertThat(mismatched).isNull();
      assertThat(strings).containsExactly(Map.entry("str", "hello"));
      assertThat(zeta.stats().hitCount()).isZero();
      assertThat(zeta.stats().missCount()).isZero();
      assertThatThrownBy(() -> zeta.peek("str", null)).isInstanceOf(NullPointerException.class);
      assertThatThrownBy(() -> zeta.peekAll(List.of("str"), null)).isInstanceOf(NullPointerException.class);
    }
  }

  @Test
  @DisplayName("lookup serves fresh hits, counts every miss, and leaves stale entries resident")
  void lookupServesFreshAndCountsMisses() throws InterruptedException {
    try (StampTestSupport support = new StampTestSupport(null)) {
      Zeta zeta = facade(support.cache, null);
      support.cache.putLocal("fresh", "v-fresh", 60_000L, 30_000L);
      support.cache.putLocal("stale", "v-stale", 60_000L, 1L);
      support.cache.putLocal("expired", "v-expired", 1L, -1L);
      Thread.sleep(5L);

      assertThat(zeta.<String>lookup("fresh")).isEqualTo("v-fresh");
      assertThat(zeta.<String>lookup("stale")).isNull();
      assertThat(zeta.<String>lookup("expired")).isNull();
      assertThat(zeta.<String>lookup("absent")).isNull();
      assertThat(zeta.<String>lookup("fresh")).isEqualTo("v-fresh");

      assertThat(zeta.stats().hitCount()).isEqualTo(2);
      assertThat(zeta.stats().missCount()).isEqualTo(3);
      assertThat(support.cache.<String>peek("stale")).isEqualTo("v-stale");
      assertThat(support.l1.getIfPresent("expired")).as("hard-expired evicted on lookup").isNull();
    }
  }

  @Test
  @DisplayName("lookupAll skips invalid keys, collapses duplicates once, and keeps insertion order")
  void lookupAllDedupsAndCountsOncePerKey() throws InterruptedException {
    try (StampTestSupport support = new StampTestSupport(null)) {
      Zeta zeta = facade(support.cache, null);
      support.cache.putLocal("fresh", "v-fresh", 60_000L, 30_000L);
      support.cache.putLocal("alpha", "v-alpha", 60_000L, 30_000L);
      support.cache.putLocal("stale", "v-stale", 60_000L, 1L);
      support.cache.putLocal("expired", "v-expired", 1L, -1L);
      Thread.sleep(5L);

      Map<String, String> values = zeta.lookupAll(
        Arrays.asList("fresh", null, " ", "stale", "alpha", "expired", "absent", "fresh")
      );

      assertThat(values).containsExactly(Map.entry("fresh", "v-fresh"), Map.entry("alpha", "v-alpha"));
      assertThat(zeta.stats().hitCount()).isEqualTo(2);
      assertThat(zeta.stats().missCount()).isEqualTo(3);
      assertThatThrownBy(() -> zeta.lookupAll(null)).isInstanceOf(NullPointerException.class);
    }
  }
}
